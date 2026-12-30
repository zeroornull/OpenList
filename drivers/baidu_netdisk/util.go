package baidu_netdisk

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	stdpath "path"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/OpenListTeam/OpenList/v4/drivers/base"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/avast/retry-go"
	"github.com/go-resty/resty/v2"
	log "github.com/sirupsen/logrus"
)

// do others that not defined in Driver interface

func (d *BaiduNetdisk) refreshToken() error {
	err := d._refreshToken()
	if err != nil && errors.Is(err, errs.EmptyToken) {
		err = d._refreshToken()
	}
	return err
}

func (d *BaiduNetdisk) _refreshToken() error {
	// 使用在线API刷新Token，无需ClientID和ClientSecret
	if d.UseOnlineAPI && len(d.APIAddress) > 0 {
		u := d.APIAddress
		var resp struct {
			RefreshToken string `json:"refresh_token"`
			AccessToken  string `json:"access_token"`
			ErrorMessage string `json:"text"`
		}
		_, err := base.RestyClient.R().
			SetResult(&resp).
			SetQueryParams(map[string]string{
				"refresh_ui": d.RefreshToken,
				"server_use": "true",
				"driver_txt": "baiduyun_go",
			}).
			Get(u)
		if err != nil {
			return err
		}
		if resp.RefreshToken == "" || resp.AccessToken == "" {
			if resp.ErrorMessage != "" {
				return fmt.Errorf("failed to refresh token: %s", resp.ErrorMessage)
			}
			return fmt.Errorf("empty token returned from official API, a wrong refresh token may have been used")
		}
		d.AccessToken = resp.AccessToken
		d.RefreshToken = resp.RefreshToken
		op.MustSaveDriverStorage(d)
		return nil
	}
	// 使用本地客户端的情况下检查是否为空
	if d.ClientID == "" || d.ClientSecret == "" {
		return fmt.Errorf("empty ClientID or ClientSecret")
	}
	// 走原有的刷新逻辑
	u := "https://openapi.baidu.com/oauth/2.0/token"
	var resp base.TokenResp
	var e TokenErrResp
	_, err := base.RestyClient.R().
		SetResult(&resp).
		SetError(&e).
		SetQueryParams(map[string]string{
			"grant_type":    "refresh_token",
			"refresh_token": d.RefreshToken,
			"client_id":     d.ClientID,
			"client_secret": d.ClientSecret,
		}).
		Get(u)
	if err != nil {
		return err
	}
	if e.Error != "" {
		return fmt.Errorf("%s : %s", e.Error, e.ErrorDescription)
	}
	if resp.RefreshToken == "" {
		return errs.EmptyToken
	}
	d.AccessToken, d.RefreshToken = resp.AccessToken, resp.RefreshToken
	op.MustSaveDriverStorage(d)
	return nil
}

func (d *BaiduNetdisk) request(furl string, method string, callback base.ReqCallback, resp interface{}) ([]byte, error) {
	return d.requestCtx(context.Background(), furl, method, callback, resp)
}

func (d *BaiduNetdisk) requestCtx(ctx context.Context, furl string, method string, callback base.ReqCallback, resp interface{}) ([]byte, error) {
	return d.requestCtxWithRetry(ctx, furl, method, callback, resp, true)
}

func (d *BaiduNetdisk) requestCtxWithRetry(ctx context.Context, furl string, method string, callback base.ReqCallback, resp interface{}, retryAmbiguous bool) ([]byte, error) {
	var body []byte
	var waited time.Duration
	attempt := 0
	reqStart := time.Now()
	var apiMethod, apiOpera string
	err := retry.Do(func() error {
		attempt++
		// Wait for the shared rate-limit breaker, but never longer than the
		// per-call budget in total.
		p, w, ok, err := d.cooldown.acquire(ctx, d.cooldown.budget()-waited)
		waited += w
		if err != nil {
			return retry.Unrecoverable(err)
		}
		if !ok {
			// [pending-debug] diagnostic only
			log.Warnf("[baidu-debug] cooldown budget exhausted: method=%s opera=%s attempt=%d/3 waited=%s elapsed=%s",
				apiMethod, apiOpera, attempt, waited.Truncate(time.Millisecond), time.Since(reqStart).Truncate(time.Millisecond))
			return retry.Unrecoverable(&apiError{URL: furl, Errno: errnoRateLimited})
		}
		result := outcomeOther
		defer func() { p.done(result) }()
		req := base.RestyClient.R().SetContext(ctx)
		req.SetQueryParam("access_token", d.AccessToken)
		if callback != nil {
			callback(req)
		}
		if resp != nil {
			req.SetResult(resp)
		}
		apiMethod, apiOpera = req.QueryParam.Get("method"), req.QueryParam.Get("opera")
		res, err := req.Execute(method, furl)
		if err != nil {
			// [pending-debug] diagnostic only
			log.Warnf("[baidu-debug] req failed: method=%s opera=%s attempt=%d/3 elapsed=%s err=%v",
				apiMethod, apiOpera, attempt, time.Since(reqStart).Truncate(time.Millisecond), err)
			if ctx.Err() != nil {
				return retry.Unrecoverable(ctx.Err())
			}
			if !retryAmbiguous {
				return retry.Unrecoverable(err)
			}
			return err
		}
		log.Debugf("[baidu_netdisk] req: %s, resp: %s", furl, res.String())
		callErr := classifyAPIResponse(furl, res.StatusCode(), res.Body())
		if callErr != nil {
			apiErr, _ := asAPIError(callErr)
			errno := 0
			rateLimited, notExist := false, false
			if apiErr != nil {
				errno = apiErr.Errno
				rateLimited = apiErr.RateLimited()
				notExist = apiErr.NotExist()
			}
			// [pending-debug] diagnostic only; the body never contains the access token
			log.Warnf("[baidu-debug] req errno: method=%s opera=%s attempt=%d/3 errno=%d rate_limited=%v not_exist=%v waited=%s elapsed=%s http=%d resp=%s err=%v",
				apiMethod, apiOpera, attempt, errno, rateLimited, notExist, waited.Truncate(time.Millisecond),
				time.Since(reqStart).Truncate(time.Millisecond), res.StatusCode(), debugTrunc(res.String(), 600), callErr)
		} else if attempt > 1 {
			log.Warnf("[baidu-debug] req succeeded after retry: method=%s opera=%s attempt=%d/3 waited=%s elapsed=%s resp=%s",
				apiMethod, apiOpera, attempt, waited.Truncate(time.Millisecond), time.Since(reqStart).Truncate(time.Millisecond), debugTrunc(res.String(), 600))
		}
		if callErr == nil {
			result = outcomeSuccess
			body = res.Body()
			return nil
		}
		apiErr, isAPI := asAPIError(callErr)
		if isAPI && apiErr.RateLimited() {
			result = outcomeRateLimited
			return apiErr
		}
		if _, isHTTP := asHTTPAPIError(callErr); isHTTP || asInvalidStatus(callErr) {
			// Gateway / transport-class failures are not a Baidu verdict.
			result = outcomeOther
		} else {
			// Baidu answered without throttling: as far as the breaker is
			// concerned this is a success, even if the call itself failed.
			result = outcomeSuccess
		}
		if isAPI && apiErr.NotExist() {
			// permanent; callers such as Remove decide whether that is fine
			return retry.Unrecoverable(apiErr)
		}
		errno := 0
		if isAPI {
			errno = apiErr.Errno
		}
		// NOTE: per the filemanager docs 111 means "an async task is running",
		// but it has always been treated as token expiry here; kept unchanged.
		// Upstream #3232 added 20016/20017 to the token-refresh list.
		if utils.SliceContains([]int{111, -6, 20016, 20017}, errno) {
			log.Info("[baidu_netdisk] refreshing baidu_netdisk token.")
			err2 := d.refreshToken()
			if err2 != nil {
				return retry.Unrecoverable(err2)
			}
		}

		if errno == 31023 && d.DownloadAPI == "crack_video" {
			body = res.Body()
			return nil
		}

		if !retryAmbiguous {
			// For non-idempotent create calls, only explicit pre-execution rejections
			// (31034 rate limit and 111/-6 token refresh, handled above) may retry here.
			// Ambiguous failures (5xx, non-JSON, empty body) return immediately so
			// create() can verify whether Baidu persisted the file before deciding.
			if !(isAPI && utils.SliceContains([]int{111, -6, 20016, 20017}, errno)) {
				return retry.Unrecoverable(callErr)
			}
		}
		if !retryableAPICallError(callErr) {
			return retry.Unrecoverable(callErr)
		}
		return callErr
	},
		retry.Context(ctx),
		retry.LastErrorOnly(true),
		retry.Attempts(3),
		retry.Delay(requestRetryDelay),
		retry.DelayType(func(n uint, err error, config *retry.Config) time.Duration {
			if e, ok := asAPIError(err); ok && e.RateLimited() {
				return 0 // the shared cooldown provides the delay
			}
			return retry.BackOffDelay(n, err, config)
		}))
	return body, err
}

// requestRetryDelay is the base backoff between Baidu API retries. Tests may
// shorten it so persistent 5xx cases do not sleep for seconds.
var requestRetryDelay = time.Second

func asInvalidStatus(err error) bool {
	_, ok := asInvalidAPIResponse(err)
	return ok
}

// classifyAPIResponse turns an HTTP reply into an error. HTTP 2xx with errno 0
// JSON is success. Gateway pages, empty bodies, and non-2xx statuses are errors
// so callers never treat a 504 as a completed create.
func classifyAPIResponse(furl string, status int, body []byte) error {
	apiErr := parseAPIError(furl, body)
	if status < 200 || status >= 300 {
		httpErr := &httpAPIError{
			URL:    furl,
			Status: status,
			Body:   debugTrunc(strings.TrimSpace(string(body)), 200),
		}
		if e, ok := asAPIError(apiErr); ok {
			httpErr.API = e
		}
		return httpErr
	}
	return apiErr
}

func (d *BaiduNetdisk) get(pathname string, params map[string]string, resp interface{}) ([]byte, error) {
	return d.getCtx(context.Background(), pathname, params, resp)
}

func (d *BaiduNetdisk) getCtx(ctx context.Context, pathname string, params map[string]string, resp interface{}) ([]byte, error) {
	return d.requestCtx(ctx, "https://pan.baidu.com/rest/2.0"+pathname, http.MethodGet, func(req *resty.Request) {
		req.SetQueryParams(params)
	}, resp)
}

func (d *BaiduNetdisk) postForm(pathname string, params map[string]string, form map[string]string, resp interface{}) ([]byte, error) {
	return d.postFormCtx(context.Background(), pathname, params, form, resp)
}

func (d *BaiduNetdisk) postFormCtx(ctx context.Context, pathname string, params map[string]string, form map[string]string, resp interface{}) ([]byte, error) {
	return d.postFormCtxWithRetry(ctx, pathname, params, form, resp, true)
}

func (d *BaiduNetdisk) postFormCtxWithRetry(ctx context.Context, pathname string, params map[string]string, form map[string]string, resp interface{}, retryAmbiguous bool) ([]byte, error) {
	return d.requestCtxWithRetry(ctx, "https://pan.baidu.com/rest/2.0"+pathname, http.MethodPost, func(req *resty.Request) {
		req.SetQueryParams(params)
		req.SetFormData(form)
	}, resp, retryAmbiguous)
}

func (d *BaiduNetdisk) getFiles(dir string) ([]File, error) {
	start := 0
	limit := 1000
	params := map[string]string{
		"method": "list",
		"dir":    dir,
		"web":    "web",
	}
	if d.OrderBy != "" {
		params["order"] = d.OrderBy
		if d.OrderDirection == "desc" {
			params["desc"] = "1"
		}
	}
	res := make([]File, 0)
	for {
		params["start"] = strconv.Itoa(start)
		params["limit"] = strconv.Itoa(limit)
		var resp ListResp
		_, err := d.get("/xpan/file", params, &resp)
		if err != nil {
			return nil, err
		}
		if len(resp.List) == 0 {
			break
		}

		if d.OnlyListVideoFile {
			for _, file := range resp.List {
				if file.Isdir == 1 || file.Category == 1 {
					res = append(res, file)
				}
			}
		} else {
			res = append(res, resp.List...)
		}

		if len(resp.List) < limit {
			break
		}
		start += limit
	}
	return res, nil
}

func (d *BaiduNetdisk) linkOfficial(file model.Obj, _ model.LinkArgs) (*model.Link, error) {
	var resp DownloadResp
	params := map[string]string{
		"method": "filemetas",
		"fsids":  fmt.Sprintf("[%s]", file.GetID()),
		"dlink":  "1",
	}
	_, err := d.get("/xpan/multimedia", params, &resp)
	if err != nil {
		return nil, err
	}
	u := fmt.Sprintf("%s&access_token=%s", resp.List[0].Dlink, d.AccessToken)
	res, err := base.NoRedirectClient.R().SetHeader("User-Agent", "pan.baidu.com").Head(u)
	if err != nil {
		return nil, err
	}
	// if res.StatusCode() == 302 {
	u = res.Header().Get("location")
	//}

	exp := time.Hour
	return &model.Link{
		URL: u,
		Header: http.Header{
			"User-Agent": []string{"pan.baidu.com"},
		},
		Expiration: &exp,
	}, nil
}

func (d *BaiduNetdisk) linkCrack(file model.Obj, _ model.LinkArgs) (*model.Link, error) {
	var resp DownloadResp2
	param := map[string]string{
		"target": fmt.Sprintf("[\"%s\"]", file.GetPath()),
		"dlink":  "1",
		"web":    "5",
		"origin": "dlna",
	}
	_, err := d.request("https://pan.baidu.com/api/filemetas", http.MethodGet, func(req *resty.Request) {
		req.SetQueryParams(param)
	}, &resp)
	if err != nil {
		return nil, err
	}

	return &model.Link{
		URL: resp.Info[0].Dlink,
		Header: http.Header{
			"User-Agent": []string{d.CustomCrackUA},
		},
	}, nil
}

func (d *BaiduNetdisk) linkCrackVideo(file model.Obj, _ model.LinkArgs) (*model.Link, error) {
	param := map[string]string{
		"type":       "VideoURL",
		"path":       file.GetPath(),
		"fs_id":      file.GetID(),
		"devuid":     "0%1",
		"clienttype": "1",
		"channel":    "android_15_25010PN30C_bd-netdisk_1523a",
		"nom3u8":     "1",
		"dlink":      "1",
		"media":      "1",
		"origin":     "dlna",
	}
	resp, err := d.request("https://pan.baidu.com/api/mediainfo", http.MethodGet, func(req *resty.Request) {
		req.SetQueryParams(param)
	}, nil)
	if err != nil {
		return nil, err
	}

	return &model.Link{
		URL: utils.Json.Get(resp, "info", "dlink").ToString(),
		Header: http.Header{
			"User-Agent": []string{d.CustomCrackUA},
		},
	}, nil
}

func (d *BaiduNetdisk) manage(ctx context.Context, opera string, filelist any) ([]byte, error) {
	params := map[string]string{
		"method": "filemanager",
		"opera":  opera,
	}
	marshal, _ := utils.Json.MarshalToString(filelist)
	return d.postFormCtx(ctx, "/xpan/file", params, map[string]string{
		"async":    "0",
		"filelist": marshal,
		"ondup":    "fail",
	}, nil)
}

var (
	errIncompleteCreateResult = errors.New("baidu create returned incomplete file metadata")
	// createVerifyDelays controls the read-only parent directory poll schedule
	// after an ambiguous create failure (5xx, timeout, non-JSON, incomplete 200).
	// Tests may shorten these delays.
	createVerifyDelays    = []time.Duration{1 * time.Second, 2 * time.Second}
	createVerifyListLimit = 50
	// createVerifyClockSkew tolerates minor clock skew (seconds) between the
	// local host and Baidu server_mtime when verifying a freshly created file.
	createVerifyClockSkew int64 = 2
)

type createVerifyOpts struct {
	contentMd5  string
	singleSlice bool
}

type createVerifySpec struct {
	path          string
	size          int64
	isdir         int
	contentMd5    string
	singleSlice   bool
	localMtime    int64
	minServerTime int64
}

func normalizeCreateConcurrency(n int) int {
	if n <= 0 {
		return DEFAULT_CREATE_CONCURRENCY
	}
	if n > MAX_CREATE_CONCURRENCY {
		return MAX_CREATE_CONCURRENCY
	}
	return n
}

func (d *BaiduNetdisk) initCreateSem() {
	d.createSemMu.Lock()
	defer d.createSemMu.Unlock()
	d.CreateConcurrency = normalizeCreateConcurrency(d.CreateConcurrency)
	d.createSem = make(chan struct{}, d.CreateConcurrency)
}

func (d *BaiduNetdisk) getCreateSem() chan struct{} {
	d.createSemMu.Lock()
	defer d.createSemMu.Unlock()
	if d.createSem == nil {
		d.CreateConcurrency = normalizeCreateConcurrency(d.CreateConcurrency)
		d.createSem = make(chan struct{}, d.CreateConcurrency)
	}
	return d.createSem
}

func (d *BaiduNetdisk) acquireCreateSlot(ctx context.Context) (func(), error) {
	sem := d.getCreateSem()
	select {
	case sem <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() { <-sem })
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func isAmbiguousCreateError(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	if errors.Is(err, errIncompleteCreateResult) {
		return true
	}
	if e, ok := asHTTPAPIError(err); ok {
		if e.API != nil && e.API.RateLimited() {
			return false
		}
		return e.Status == 0 || e.Status >= 500
	}
	if _, ok := asInvalidAPIResponse(err); ok {
		return true
	}
	if _, ok := asAPIError(err); ok {
		// Explicit Baidu JSON errno (e.g. 31034, 31079, -9): not ambiguous.
		return false
	}
	// Transport / timeout error while caller context is still alive.
	return true
}

func md5Matches(remoteMd5, expectedMd5 string) bool {
	if remoteMd5 == "" || expectedMd5 == "" {
		return false
	}
	if strings.EqualFold(remoteMd5, expectedMd5) {
		return true
	}
	return len(remoteMd5) == 32 && strings.EqualFold(DecryptMd5(remoteMd5), expectedMd5)
}

// matchesCreatedFile checks whether a parent-directory listing entry is strong
// evidence that THIS create call persisted on Baidu, without mistaking an older
// version of the same path (e.g. kopia.maintenance overwrite) for success.
func matchesCreatedFile(spec createVerifySpec, f File) bool {
	if validateFileResult(spec.path, f) != nil {
		return false
	}
	if f.Isdir != spec.isdir {
		return false
	}
	if spec.isdir == 1 {
		st := f.ServerMtime
		if st == 0 {
			st = f.ServerCtime
		}
		if st == 0 {
			st = f.Mtime
		}
		return st > 0 && st >= spec.minServerTime
	}
	if f.Size != spec.size {
		return false
	}
	serverTime := f.ServerMtime
	if serverTime == 0 {
		serverTime = f.Mtime
	}
	md5OK := md5Matches(f.Md5, spec.contentMd5)
	if serverTime > 0 {
		if serverTime < spec.minServerTime {
			return false
		}
	} else if !md5OK {
		// Neither server_mtime nor matching MD5: refuse to guess.
		return false
	}
	if spec.singleSlice && spec.contentMd5 != "" && f.Md5 != "" && !md5OK {
		return false
	}
	if spec.localMtime > 0 && f.LocalMtime > 0 && f.LocalMtime != spec.localMtime {
		return false
	}
	return true
}

func (d *BaiduNetdisk) listRecent(ctx context.Context, dir string, limit int) ([]File, error) {
	if dir == "" {
		dir = "/"
	}
	params := map[string]string{
		"method": "list",
		"dir":    dir,
		"order":  "time",
		"desc":   "1",
		"start":  "0",
		"limit":  strconv.Itoa(limit),
		"web":    "web",
	}
	var resp ListResp
	_, err := d.getCtx(ctx, "/xpan/file", params, &resp)
	if err != nil {
		return nil, err
	}
	return resp.List, nil
}

func (d *BaiduNetdisk) verifyCreatedFile(ctx context.Context, spec createVerifySpec) (File, bool, error) {
	parentDir := stdpath.Dir(spec.path)
	var lastErr error
	for i, delay := range createVerifyDelays {
		if delay > 0 {
			t := time.NewTimer(delay)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				return File{}, false, ctx.Err()
			}
		}
		files, err := d.listRecent(ctx, parentDir, createVerifyListLimit)
		if err != nil {
			lastErr = err
			log.Warnf("[baidu_netdisk] create verify poll %d/%d list failed: dir=%q path=%q err=%v",
				i+1, len(createVerifyDelays), parentDir, spec.path, err)
			continue
		}
		for _, f := range files {
			if matchesCreatedFile(spec, f) {
				return f, true, nil
			}
		}
	}
	return File{}, false, lastErr
}

func (d *BaiduNetdisk) create(ctx context.Context, path string, size int64, isdir int, uploadid, block_list string, resp any, mtime, ctime int64, opts createVerifyOpts) ([]byte, error) {
	params := map[string]string{
		"method": "create",
	}
	form := map[string]string{
		"path":  path,
		"size":  strconv.FormatInt(size, 10),
		"isdir": strconv.Itoa(isdir),
		"rtype": "3",
	}
	if mtime != 0 && ctime != 0 {
		joinTime(form, ctime, mtime)
	}

	if uploadid != "" {
		form["uploadid"] = uploadid
	}
	if block_list != "" {
		form["block_list"] = block_list
	}

	createStart := time.Now()
	release, err := d.acquireCreateSlot(ctx)
	if err != nil {
		return nil, err
	}
	raw, err := d.postFormCtxWithRetry(ctx, "/xpan/file", params, form, resp, false)
	// Release the create concurrency slot before any read-only verification sleep/list.
	release()

	if err == nil {
		if f, ok := resp.(*File); ok {
			if verr := validateFileResult(path, *f); verr != nil {
				err = fmt.Errorf("%w: %v", errIncompleteCreateResult, verr)
			}
		}
	}
	if err == nil {
		return raw, nil
	}

	// On ambiguous failures (504/5xx, timeout, non-JSON, incomplete 200), do NOT
	// blindly send a second create (which could race an async server-side create
	// or hit an invalidated uploadid). Instead, check the parent directory first.
	if f, ok := resp.(*File); ok && isAmbiguousCreateError(ctx, err) {
		spec := createVerifySpec{
			path:          path,
			size:          size,
			isdir:         isdir,
			contentMd5:    opts.contentMd5,
			singleSlice:   opts.singleSlice,
			localMtime:    mtime,
			minServerTime: createStart.Unix() - createVerifyClockSkew,
		}
		found, matched, verifyErr := d.verifyCreatedFile(ctx, spec)
		if matched {
			*f = found
			log.Warnf("[baidu_netdisk] recovered ambiguous create via parent list verify: path=%q fs_id=%d size=%d elapsed=%s orig_err=%v",
				path, found.FsId, found.Size, time.Since(createStart).Truncate(time.Millisecond), err)
			return raw, nil
		}
		if verifyErr != nil {
			log.Warnf("[baidu_netdisk] create verify failed after ambiguous error: path=%q elapsed=%s orig_err=%v verify_err=%v",
				path, time.Since(createStart).Truncate(time.Millisecond), err, verifyErr)
		} else {
			log.Warnf("[baidu_netdisk] create verify did not find file after ambiguous error: path=%q elapsed=%s orig_err=%v",
				path, time.Since(createStart).Truncate(time.Millisecond), err)
		}
	}

	return raw, err
}

// validateFileResult rejects create/precreate payloads that cannot identify the
// written object. An empty path becomes name "." in fileToObj, which is the
// production pending-put mismatch.
func validateFileResult(requested string, f File) error {
	if f.FsId == 0 || f.Path == "" || (f.Isdir == 0 && f.ServerFilename == "") {
		return fmt.Errorf("baidu returned incomplete file metadata for %s: %s", requested, debugFileSummary(f))
	}
	if requested != "" && f.Path != requested {
		return fmt.Errorf("baidu returned path %q, want %q", f.Path, requested)
	}
	return nil
}

func joinTime(form map[string]string, ctime, mtime int64) {
	form["local_mtime"] = strconv.FormatInt(mtime, 10)
	form["local_ctime"] = strconv.FormatInt(ctime, 10)
}

const (
	DefaultSliceSize int64 = 4 * utils.MB
	VipSliceSize     int64 = 16 * utils.MB
	SVipSliceSize    int64 = 32 * utils.MB

	MaxSliceNum       = 2048 // 文档写的是 1024/没写 ，但实际测试是 2048
	SliceStep   int64 = 1 * utils.MB
)

func (d *BaiduNetdisk) getSliceSize(filesize int64) int64 {
	// 非会员固定为 4MB
	if d.vipType == 0 {
		if d.CustomUploadPartSize != 0 {
			log.Warnf("[baidu_netdisk] CustomUploadPartSize is not supported for non-vip user, use DefaultSliceSize")
		}
		if filesize > MaxSliceNum*DefaultSliceSize {
			log.Warnf("[baidu_netdisk] File size(%d) is too large, may cause upload failure", filesize)
		}

		return DefaultSliceSize
	}

	if d.CustomUploadPartSize != 0 {
		if d.CustomUploadPartSize < DefaultSliceSize {
			log.Warnf("[baidu_netdisk] CustomUploadPartSize(%d) is less than DefaultSliceSize(%d), use DefaultSliceSize", d.CustomUploadPartSize, DefaultSliceSize)
			return DefaultSliceSize
		}

		if d.vipType == 1 && d.CustomUploadPartSize > VipSliceSize {
			log.Warnf("[baidu_netdisk] CustomUploadPartSize(%d) is greater than VipSliceSize(%d), use VipSliceSize", d.CustomUploadPartSize, VipSliceSize)
			return VipSliceSize
		}

		if d.vipType == 2 && d.CustomUploadPartSize > SVipSliceSize {
			log.Warnf("[baidu_netdisk] CustomUploadPartSize(%d) is greater than SVipSliceSize(%d), use SVipSliceSize", d.CustomUploadPartSize, SVipSliceSize)
			return SVipSliceSize
		}

		return d.CustomUploadPartSize
	}

	maxSliceSize := DefaultSliceSize

	switch d.vipType {
	case 1:
		maxSliceSize = VipSliceSize
	case 2:
		maxSliceSize = SVipSliceSize
	}

	// upload on low bandwidth
	if d.LowBandwithUploadMode {
		size := DefaultSliceSize

		for size <= maxSliceSize {
			if filesize <= MaxSliceNum*size {
				return size
			}

			size += SliceStep
		}
	}

	if filesize > MaxSliceNum*maxSliceSize {
		log.Warnf("[baidu_netdisk] File size(%d) is too large, may cause upload failure", filesize)
	}

	return maxSliceSize
}

func (d *BaiduNetdisk) quota(ctx context.Context) (model.DiskUsage, error) {
	var resp QuotaResp
	_, err := d.request("https://pan.baidu.com/api/quota", http.MethodGet, func(req *resty.Request) {
		req.SetContext(ctx)
	}, &resp)
	if err != nil {
		return model.DiskUsage{}, err
	}
	return model.DiskUsage{TotalSpace: resp.Total, UsedSpace: resp.Used}, nil
}

// getUploadUrl 从开放平台获取上传域名/地址，并发请求会被合并，结果会在 uploadid 生命周期内复用。
// 如果获取失败，则返回 Upload API设置项。
func (d *BaiduNetdisk) getUploadUrl(path, uploadId string) string {
	if !d.UseDynamicUploadAPI || uploadId == "" {
		return d.UploadAPI
	}

	uploadUrl, err := d.requestForUploadUrl(path, uploadId)
	if err != nil {
		return d.UploadAPI
	}
	return uploadUrl
}

// requestForUploadUrl 请求获取上传地址。
// 实测此接口不需要认证，传method和upload_version就行，不过还是按文档规范调用。
// https://pan.baidu.com/union/doc/Mlvw5hfnr
func (d *BaiduNetdisk) requestForUploadUrl(path, uploadId string) (string, error) {
	params := map[string]string{
		"method":         "locateupload",
		"appid":          "250528",
		"path":           path,
		"uploadid":       uploadId,
		"upload_version": "2.0",
	}
	apiUrl := "https://d.pcs.baidu.com/rest/2.0/pcs/file"
	var resp UploadServerResp
	_, err := d.request(apiUrl, http.MethodGet, func(req *resty.Request) {
		req.SetQueryParams(params)
	}, &resp)
	if err != nil {
		return "", err
	}
	// 应该是https开头的一个地址
	var uploadUrl string
	if len(resp.Servers) > 0 {
		uploadUrl = resp.Servers[0].Server
	} else if len(resp.BakServers) > 0 {
		uploadUrl = resp.BakServers[0].Server
	}
	if uploadUrl == "" {
		return "", errors.New("upload URL is empty")
	}
	return uploadUrl, nil
}

// func encodeURIComponent(str string) string {
// 	r := url.QueryEscape(str)
// 	r = strings.ReplaceAll(r, "+", "%20")
// 	return r
// }

func DecryptMd5(encryptMd5 string) string {
	if _, err := hex.DecodeString(encryptMd5); err == nil {
		return encryptMd5
	}

	var out strings.Builder
	out.Grow(len(encryptMd5))
	for i, n := 0, int64(0); i < len(encryptMd5); i++ {
		if i == 9 {
			n = int64(unicode.ToLower(rune(encryptMd5[i])) - 'g')
		} else {
			n, _ = strconv.ParseInt(encryptMd5[i:i+1], 16, 64)
		}
		out.WriteString(strconv.FormatInt(n^int64(15&i), 16))
	}

	encryptMd5 = out.String()
	return encryptMd5[8:16] + encryptMd5[:8] + encryptMd5[24:32] + encryptMd5[16:24]
}

func EncryptMd5(originalMd5 string) string {
	reversed := originalMd5[8:16] + originalMd5[:8] + originalMd5[24:32] + originalMd5[16:24]

	var out strings.Builder
	out.Grow(len(reversed))
	for i, n := 0, int64(0); i < len(reversed); i++ {
		n, _ = strconv.ParseInt(reversed[i:i+1], 16, 64)
		n ^= int64(15 & i)
		if i == 9 {
			out.WriteRune(rune(n) + 'g')
		} else {
			out.WriteString(strconv.FormatInt(n, 16))
		}
	}
	return out.String()
}

// debugTrunc shortens s for diagnostic logs.
func debugTrunc(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "...(truncated)"
}

// debugFileSummary describes a Baidu file record for diagnostic logs.
func debugFileSummary(f File) string {
	return fmt.Sprintf("fs_id=%d path=%q server_filename=%q size=%d", f.FsId, f.Path, f.ServerFilename, f.Size)
}

// debugFileIncomplete reports whether a create/precreate result lacks the fields used to build the returned object.
func debugFileIncomplete(f File) bool {
	return f.FsId == 0 || f.Path == "" || f.ServerFilename == ""
}
