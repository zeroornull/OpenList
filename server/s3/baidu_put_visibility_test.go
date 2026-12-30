package s3

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/OpenListTeam/OpenList/v4/drivers/baidu_netdisk"
	"github.com/OpenListTeam/OpenList/v4/drivers/base"
	"github.com/OpenListTeam/OpenList/v4/drivers/local"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/gofakes3"
	"github.com/go-resty/resty/v2"
)

const baiduNginx504 = `<html><head><title>504 Gateway Time-out</title></head><body>504 Gateway Time-out</body></html>`

type s3BaiduMock struct {
	mu            sync.Mutex
	createHandler func(call int64, r *http.Request) (int, string, string)
	createCalls   atomic.Int64
	precreateType int
	precreateInfo map[string]any
	listHidden    atomic.Bool
	files         map[string]s3BaiduFile
	rtypes        []string
	paths         []string
	dlink         string
}

type s3BaiduFile struct {
	Path        string
	Name        string
	Size        int64
	FsID        int64
	ServerMtime int64
	Md5         string
}

func (m *s3BaiduMock) RoundTrip(r *http.Request) (*http.Response, error) {
	_ = r.ParseForm()
	method := r.URL.Query().Get("method")
	status, ctype, body := 200, "application/json", `{"errno":0}`
	switch method {
	case "uinfo":
		body = `{"errno":0,"vip_type":0}`
	case "list":
		dir := r.URL.Query().Get("dir")
		m.mu.Lock()
		list := make([]map[string]any, 0)
		if dir == "/" {
			list = append(list, map[string]any{
				"fs_id": 1, "path": "/velero_k3s_pvc_backup", "server_filename": "velero_k3s_pvc_backup", "size": 0, "isdir": 1,
			})
		}
		isVerifyList := r.URL.Query().Get("order") == "time" && r.URL.Query().Get("desc") == "1"
		if !m.listHidden.Load() || isVerifyList {
			for _, f := range m.files {
				parent := f.Path[:strings.LastIndex(f.Path, "/")]
				if parent == "" {
					parent = "/"
				}
				if parent == dir {
					entry := map[string]any{
						"fs_id": f.FsID, "path": f.Path, "server_filename": f.Name, "size": f.Size, "isdir": 0,
					}
					if f.ServerMtime > 0 {
						entry["server_mtime"] = f.ServerMtime
					}
					if f.Md5 != "" {
						entry["md5"] = f.Md5
					}
					list = append(list, entry)
				}
			}
		}
		m.mu.Unlock()
		b, _ := json.Marshal(map[string]any{"errno": 0, "list": list})
		body = string(b)
	case "precreate":
		m.mu.Lock()
		rt := m.precreateType
		info := m.precreateInfo
		m.mu.Unlock()
		if rt == 0 {
			rt = 1
		}
		if rt == 2 {
			if info == nil {
				path := r.Form.Get("path")
				name := path[strings.LastIndex(path, "/")+1:]
				info = map[string]any{"fs_id": 99, "path": path, "server_filename": name, "size": 7, "isdir": 0}
			}
			b, _ := json.Marshal(map[string]any{"errno": 0, "return_type": 2, "info": info})
			body = string(b)
			break
		}
		body = `{"errno":0,"return_type":1,"uploadid":"up-1","block_list":[0]}`
	case "create":
		n := m.createCalls.Add(1)
		m.mu.Lock()
		m.rtypes = append(m.rtypes, r.Form.Get("rtype"))
		m.paths = append(m.paths, r.Form.Get("path"))
		h := m.createHandler
		m.mu.Unlock()
		if h != nil {
			status, ctype, body = h(n, r)
			if status == 200 && strings.Contains(body, `"errno":0`) && strings.Contains(body, `"fs_id"`) {
				path := r.Form.Get("path")
				name := path[strings.LastIndex(path, "/")+1:]
				m.mu.Lock()
				m.files[path] = s3BaiduFile{Path: path, Name: name, Size: 7, FsID: 99}
				m.mu.Unlock()
			}
			break
		}
		path := r.Form.Get("path")
		name := path[strings.LastIndex(path, "/")+1:]
		m.mu.Lock()
		m.files[path] = s3BaiduFile{Path: path, Name: name, Size: 7, FsID: 99}
		m.mu.Unlock()
		b, _ := json.Marshal(map[string]any{
			"errno": 0, "fs_id": 99, "path": path, "server_filename": name, "size": 7, "isdir": 0,
		})
		body = string(b)
	case "filemetas":
		m.mu.Lock()
		dlink := m.dlink
		m.mu.Unlock()
		body = `{"errno":0,"list":[{"dlink":"` + dlink + `"}]}`
	}
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{ctype}},
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    r,
	}, nil
}

func setupBaiduS3(t *testing.T, mock *s3BaiduMock) *httptest.Server {
	t.Helper()
	if mock.files == nil {
		mock.files = map[string]s3BaiduFile{}
	}
	pcs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"md5":"d41d8cd98f00b204e9800998ecf8427e"}`))
	}))
	t.Cleanup(pcs.Close)

	download := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Location", "http://"+r.Host+"/real")
			w.WriteHeader(http.StatusFound)
			return
		}
		_, _ = w.Write([]byte("payload"))
	}))
	t.Cleanup(download.Close)
	mock.dlink = download.URL + "/file"

	oldResty, oldNoRedir := base.RestyClient, base.NoRedirectClient
	base.RestyClient = resty.New().SetTransport(mock)
	base.NoRedirectClient = resty.New().SetRedirectPolicy(
		resty.RedirectPolicyFunc(func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}),
	)
	t.Cleanup(func() {
		base.RestyClient = oldResty
		base.NoRedirectClient = oldNoRedir
	})

	ctx := context.Background()
	mount := "/" + sanitizeTestName(t.Name())
	addition, _ := json.Marshal(map[string]any{
		"root_folder_path":       "/",
		"refresh_token":          "rt",
		"access_token":           "at",
		"upload_thread":          "1",
		"download_api":           "official",
		"order_by":               "name",
		"order_direction":        "asc",
		"custom_crack_ua":        "netdisk",
		"use_dynamic_upload_api": false,
		"upload_api":             pcs.URL,
		"upload_timeout":         5,
	})
	id, err := op.CreateStorage(ctx, model.Storage{
		Driver:          "BaiduNetdisk",
		MountPath:       mount,
		Addition:        string(addition),
		CacheExpiration: 30,
	})
	if err != nil {
		t.Fatalf("create baidu storage: %v", err)
	}
	t.Cleanup(func() { _ = op.DeleteStorageById(ctx, id) })

	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3Buckets, Value: `[{"name":"baidu","path":"` + mount + `"}]`}); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gofakes3.New(newBackend(), gofakes3.WithoutVersioning()).Server())
	t.Cleanup(srv.Close)
	return srv
}

func s3Do(t *testing.T, method, url, body string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.ContentLength = int64(len(body))
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

func TestS3PutBaiduCreate504MustNotReturn200Then404(t *testing.T) {
	mock := &s3BaiduMock{
		createHandler: func(int64, *http.Request) (int, string, string) {
			return 504, "text/html", baiduNginx504
		},
		files: map[string]s3BaiduFile{},
	}
	mock.listHidden.Store(true)
	srv := setupBaiduS3(t, mock)

	blob := "velero_k3s_pvc_backup/xn106_72dbf18826659da8116f3bea77bee477-s614e949911b0b2eb148-c1"
	putResp, putBody := s3Do(t, http.MethodPut, srv.URL+"/baidu/"+blob, "payload")
	if putResp.StatusCode == http.StatusOK {
		headResp, _ := s3Do(t, http.MethodHead, srv.URL+"/baidu/"+blob, "")
		getResp, _ := s3Do(t, http.MethodGet, srv.URL+"/baidu/"+blob, "")
		t.Fatalf("PUT 200 after Baidu create 504; immediate HEAD=%d GET=%d PUT body=%q",
			headResp.StatusCode, getResp.StatusCode, putBody)
	}
	if putResp.StatusCode < 500 {
		t.Fatalf("PUT status = %d, want 5xx so kopia retries; body=%s", putResp.StatusCode, putBody)
	}
	if mock.createCalls.Load() == 0 {
		t.Fatal("create was never called; test did not reach the production failure point")
	}

	headResp, _ := s3Do(t, http.MethodHead, srv.URL+"/baidu/"+blob, "")
	if headResp.StatusCode != http.StatusNotFound {
		t.Fatalf("HEAD after failed PUT = %d, want 404", headResp.StatusCode)
	}
}

func TestS3PutBaiduCreate5xxAndBadBodies(t *testing.T) {
	cases := []struct {
		name   string
		status int
		ctype  string
		body   string
	}{
		{"502 html", 502, "text/html", `<html>502 Bad Gateway</html>`},
		{"503 html", 503, "text/html", `<html>503 Service Temporarily Unavailable</html>`},
		{"504 plain", 504, "text/plain", "error code: 504"},
		{"200 empty", 200, "application/json", ""},
		{"200 html", 200, "text/html", baiduNginx504},
		{"200 incomplete json", 200, "application/json", `{"errno":0,"fs_id":0,"path":"","server_filename":"","size":0}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mock := &s3BaiduMock{
				createHandler: func(int64, *http.Request) (int, string, string) {
					return c.status, c.ctype, c.body
				},
				files: map[string]s3BaiduFile{},
			}
			mock.listHidden.Store(true)
			srv := setupBaiduS3(t, mock)
			blob := "velero_k3s_pvc_backup/s0bcd5d1db58ffe4fa8abbb15f80409a7-s0c6247b73cd15b06148"
			putResp, putBody := s3Do(t, http.MethodPut, srv.URL+"/baidu/"+blob, "payload")
			if putResp.StatusCode == http.StatusOK {
				t.Fatalf("PUT 200 for create response %s; body=%s", c.name, putBody)
			}
			if putResp.StatusCode < 500 {
				t.Fatalf("PUT status = %d, want 5xx; body=%s", putResp.StatusCode, putBody)
			}
			headResp, _ := s3Do(t, http.MethodHead, srv.URL+"/baidu/"+blob, "")
			if headResp.StatusCode != http.StatusNotFound {
				t.Fatalf("HEAD = %d, want 404 after failed PUT", headResp.StatusCode)
			}
		})
	}
}

func TestS3PutSuccessThenImmediateHeadGet(t *testing.T) {
	mock := &s3BaiduMock{files: map[string]s3BaiduFile{}}
	mock.listHidden.Store(true)
	srv := setupBaiduS3(t, mock)

	blob := "velero_k3s_pvc_backup/q8aba1a236688f669a11f4cbe410023c1-sd43baa0173f19190148"
	putResp, putBody := s3Do(t, http.MethodPut, srv.URL+"/baidu/"+blob, "payload")
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT status = %d body=%s", putResp.StatusCode, putBody)
	}
	headResp, _ := s3Do(t, http.MethodHead, srv.URL+"/baidu/"+blob, "")
	if headResp.StatusCode != http.StatusOK {
		t.Fatalf("immediate HEAD = %d, want 200 (pending-put visibility)", headResp.StatusCode)
	}
}

// Production 504 where Baidu actually persisted the file asynchronously:
// verify-before-retry adopts the real record without sending a 2nd create,
// S3 PUT returns 200, and immediate HEAD/GET from both the same client and a
// second client succeed even with a stale 30-minute directory cache.
func TestS3PutBaidu504AdoptedViaListThenImmediateHeadGet(t *testing.T) {
	blob := "velero_k3s_pvc_backup/qe15f5b7feb9c67c5ba7e8c6c705202b3-s28b2248f2e665ec6148"
	var mock *s3BaiduMock
	mock = &s3BaiduMock{
		createHandler: func(call int64, r *http.Request) (int, string, string) {
			p := r.Form.Get("path")
			name := p[strings.LastIndex(p, "/")+1:]
			// Simulate Baidu persisting server-side despite returning 504.
			mock.mu.Lock()
			mock.files[p] = s3BaiduFile{
				Path:        p,
				Name:        name,
				Size:        7,
				FsID:        99001,
				ServerMtime: time.Now().Unix(),
			}
			mock.mu.Unlock()
			return 504, "text/html", baiduNginx504
		},
		files: map[string]s3BaiduFile{},
	}
	mock.listHidden.Store(true)
	srv := setupBaiduS3(t, mock)

	putResp, putBody := s3Do(t, http.MethodPut, srv.URL+"/baidu/"+blob, "payload")
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT status = %d, want 200 via verify-adoption; body=%s", putResp.StatusCode, putBody)
	}
	if got := mock.createCalls.Load(); got != 1 {
		t.Fatalf("create calls = %d, want 1 (must not send a 2nd create after adoption)", got)
	}

	// Same client HEAD/GET
	headResp, _ := s3Do(t, http.MethodHead, srv.URL+"/baidu/"+blob, "")
	if headResp.StatusCode != http.StatusOK {
		t.Fatalf("same-client HEAD = %d, want 200", headResp.StatusCode)
	}
	getResp, getBody := s3Do(t, http.MethodGet, srv.URL+"/baidu/"+blob, "")
	if getResp.StatusCode != http.StatusOK || getBody != "payload" {
		t.Fatalf("same-client GET = %d body=%q, want 200 payload", getResp.StatusCode, getBody)
	}

	// Separate client HEAD/GET (simulating another kopia volume in the same repo)
	otherClient := &http.Client{}
	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/baidu/"+blob, nil)
	otherResp, err := otherClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer otherResp.Body.Close()
	otherBody, _ := io.ReadAll(otherResp.Body)
	if otherResp.StatusCode != http.StatusOK || string(otherBody) != "payload" {
		t.Fatalf("other-client GET = %d body=%q, want 200 payload", otherResp.StatusCode, string(otherBody))
	}
}

// When create 504s and the file never appears in Baidu list, S3 returns 5xx
// with no ghost entry; when the S3 client (kopia) retries PUT, it succeeds
// with rtype=3 and becomes immediately visible to HEAD/GET.
func TestS3PutRetryAfter504ThenHeadGet(t *testing.T) {
	mock := &s3BaiduMock{
		createHandler: func(call int64, r *http.Request) (int, string, string) {
			if call == 1 {
				return 504, "text/html", baiduNginx504
			}
			path := r.Form.Get("path")
			name := path[strings.LastIndex(path, "/")+1:]
			b, _ := json.Marshal(map[string]any{
				"errno": 0, "fs_id": 99, "path": path, "server_filename": name, "size": 7, "isdir": 0,
			})
			return 200, "application/json", string(b)
		},
		files: map[string]s3BaiduFile{},
	}
	mock.listHidden.Store(true)
	srv := setupBaiduS3(t, mock)

	blob := "velero_k3s_pvc_backup/qe15f5b7feb9c67c5ba7e8c6c705202b3-s28b2248f2e665ec6148"
	// 1st PUT fails with 5xx, no blind 2nd create, no ghost entry.
	putResp1, putBody1 := s3Do(t, http.MethodPut, srv.URL+"/baidu/"+blob, "payload")
	if putResp1.StatusCode < 500 {
		t.Fatalf("1st PUT status = %d, want 5xx; body=%s", putResp1.StatusCode, putBody1)
	}
	if got := mock.createCalls.Load(); got != 1 {
		t.Fatalf("after 1st PUT create calls = %d, want 1", got)
	}
	headResp1, _ := s3Do(t, http.MethodHead, srv.URL+"/baidu/"+blob, "")
	if headResp1.StatusCode != http.StatusNotFound {
		t.Fatalf("HEAD after failed PUT = %d, want 404 (no ghost entry)", headResp1.StatusCode)
	}

	// Client retries PUT -> succeeds and is immediately visible.
	putResp2, putBody2 := s3Do(t, http.MethodPut, srv.URL+"/baidu/"+blob, "payload")
	if putResp2.StatusCode != http.StatusOK {
		t.Fatalf("retried PUT status = %d body=%s", putResp2.StatusCode, putBody2)
	}
	if mock.createCalls.Load() != 2 {
		t.Fatalf("create calls = %d, want 2", mock.createCalls.Load())
	}
	mock.mu.Lock()
	for i, rt := range mock.rtypes {
		if rt != "3" {
			mock.mu.Unlock()
			t.Fatalf("create[%d] rtype=%q, want 3 (overwrite) so retry cannot rename to (1)", i, rt)
		}
	}
	mock.mu.Unlock()
	headResp2, _ := s3Do(t, http.MethodHead, srv.URL+"/baidu/"+blob, "")
	if headResp2.StatusCode != http.StatusOK {
		t.Fatalf("HEAD after retried PUT = %d, want 200", headResp2.StatusCode)
	}
	getResp2, getBody2 := s3Do(t, http.MethodGet, srv.URL+"/baidu/"+blob, "")
	if getResp2.StatusCode != http.StatusOK || getBody2 != "payload" {
		t.Fatalf("GET after retried PUT = %d body=%q, want 200 payload", getResp2.StatusCode, getBody2)
	}
}

// Overwrite 504 with only an OLD version present in Baidu list must return 5xx
// and never falsely adopt the stale version.
func TestS3PutOverwrite504OldVersionNotAdopted(t *testing.T) {
	blob := "velero_k3s_pvc_backup/kopia.maintenance"
	mock := &s3BaiduMock{
		createHandler: func(int64, *http.Request) (int, string, string) {
			return 504, "text/html", baiduNginx504
		},
		files: map[string]s3BaiduFile{
			"/" + blob: {
				Path:        "/" + blob,
				Name:        "kopia.maintenance",
				Size:        7,
				FsID:        42,
				ServerMtime: time.Now().Add(-10 * time.Minute).Unix(),
			},
		},
	}
	mock.listHidden.Store(true)
	srv := setupBaiduS3(t, mock)

	putResp, putBody := s3Do(t, http.MethodPut, srv.URL+"/baidu/"+blob, "payload")
	if putResp.StatusCode < 500 {
		t.Fatalf("overwrite PUT with stale list entry returned %d, want 5xx; body=%s", putResp.StatusCode, putBody)
	}
	if got := mock.createCalls.Load(); got != 1 {
		t.Fatalf("create calls = %d, want 1", got)
	}
}

func TestS3ConcurrentPutAndImmediateHeadGet(t *testing.T) {
	mock := &s3BaiduMock{files: map[string]s3BaiduFile{}}
	mock.listHidden.Store(true)
	srv := setupBaiduS3(t, mock)

	blob := "velero_k3s_pvc_backup/concurrent-blob"
	putResp, putBody := s3Do(t, http.MethodPut, srv.URL+"/baidu/"+blob, "payload")
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT status = %d body=%s", putResp.StatusCode, putBody)
	}

	var wg sync.WaitGroup
	errCh := make(chan string, 8)
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			resp, _ := s3Do(t, http.MethodHead, srv.URL+"/baidu/"+blob, "")
			if resp.StatusCode != http.StatusOK {
				errCh <- "HEAD " + resp.Status
			}
		}()
		go func() {
			defer wg.Done()
			resp, body := s3Do(t, http.MethodGet, srv.URL+"/baidu/"+blob, "")
			if resp.StatusCode != http.StatusOK {
				errCh <- "GET " + resp.Status + " " + body
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for msg := range errCh {
		t.Errorf("concurrent read after PUT: %s", msg)
	}
}

func TestS3PutRapidReturnType2IncompleteRejected(t *testing.T) {
	mock := &s3BaiduMock{
		precreateType: 2,
		precreateInfo: map[string]any{"fs_id": 0, "path": "", "server_filename": "", "size": 0},
		files:         map[string]s3BaiduFile{},
	}
	mock.listHidden.Store(true)
	srv := setupBaiduS3(t, mock)
	blob := "velero_k3s_pvc_backup/rapid-incomplete"
	putResp, putBody := s3Do(t, http.MethodPut, srv.URL+"/baidu/"+blob, "payload")
	if putResp.StatusCode == http.StatusOK {
		t.Fatalf("PUT 200 after incomplete precreate return_type=2; body=%s", putBody)
	}
	if putResp.StatusCode < 500 {
		t.Fatalf("PUT status = %d, want 5xx; body=%s", putResp.StatusCode, putBody)
	}
}

const putCapacityDriverName = "S3PutCapacityLocal"

type putCapacityDriver struct {
	local.Local
}

func (d *putCapacityDriver) Config() driver.Config {
	c := d.Local.Config()
	c.Name = putCapacityDriverName
	return c
}

func (d *putCapacityDriver) Put(ctx context.Context, dstDir model.Obj, stream model.FileStreamer, up driver.UpdateProgress) error {
	return errs.NewErr(errs.TemporaryCapacity, "baidu 31034")
}

func TestS3PutRateLimitReturnsSlowDown(t *testing.T) {
	ctx := context.Background()
	op.RegisterDriver(func() driver.Driver { return &putCapacityDriver{} })
	root := t.TempDir()
	addition, _ := json.Marshal(struct {
		RootFolderPath string `json:"root_folder_path"`
	}{RootFolderPath: root})
	mount := "/" + sanitizeTestName(t.Name())
	id, err := op.CreateStorage(ctx, model.Storage{Driver: putCapacityDriverName, MountPath: mount, Addition: string(addition)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = op.DeleteStorageById(ctx, id) })
	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3Buckets, Value: `[{"name":"cap","path":"` + mount + `"}]`}); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(gofakes3.New(newBackend(), gofakes3.WithoutVersioning()).Server())
	t.Cleanup(srv.Close)

	putResp, putBody := s3Do(t, http.MethodPut, srv.URL+"/cap/rate-limited", "payload")
	if putResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("PUT rate-limit status = %d, want 503 SlowDown; body=%s", putResp.StatusCode, putBody)
	}
	if !strings.Contains(putBody, string(gofakes3.ErrSlowDown)) {
		t.Fatalf("PUT rate-limit body lacks SlowDown: %s", putBody)
	}
}

// If a PUT fails ambiguously (504 + not visible during the verify window),
// op.Put invalidates the parent dirCache. If Baidu finishes persisting the file
// shortly after, the next HEAD/GET re-lists from Baidu and returns 200
// immediately without waiting 30 minutes for cache_expiration.
func TestS3PutFailureInvalidatesStaleDirCacheForLatePersist(t *testing.T) {
	blob := "velero_k3s_pvc_backup/late_persist_blob"
	mock := &s3BaiduMock{
		createHandler: func(int64, *http.Request) (int, string, string) {
			return 504, "text/html", baiduNginx504
		},
		files: map[string]s3BaiduFile{},
	}
	srv := setupBaiduS3(t, mock)

	// Prime the 30-minute dirCache for /velero_k3s_pvc_backup (empty).
	preHead, _ := s3Do(t, http.MethodHead, srv.URL+"/baidu/"+blob, "")
	if preHead.StatusCode != http.StatusNotFound {
		t.Fatalf("initial HEAD = %d, want 404", preHead.StatusCode)
	}

	// PUT fails with 5xx (verify window sees nothing).
	putResp, putBody := s3Do(t, http.MethodPut, srv.URL+"/baidu/"+blob, "payload")
	if putResp.StatusCode < 500 {
		t.Fatalf("PUT status = %d, want 5xx; body=%s", putResp.StatusCode, putBody)
	}

	// Simulate Baidu completing async persistence AFTER the failed PUT returned.
	mock.mu.Lock()
	mock.files["/"+blob] = s3BaiduFile{
		Path:        "/" + blob,
		Name:        "late_persist_blob",
		Size:        7,
		FsID:        88001,
		ServerMtime: time.Now().Unix(),
	}
	mock.mu.Unlock()

	// Next HEAD/GET must re-list from Baidu and return 200 immediately (no 30-min wait).
	headResp, _ := s3Do(t, http.MethodHead, srv.URL+"/baidu/"+blob, "")
	if headResp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD after failed PUT + late persist = %d, want 200 (dirCache must be invalidated)", headResp.StatusCode)
	}
	getResp, getBody := s3Do(t, http.MethodGet, srv.URL+"/baidu/"+blob, "")
	if getResp.StatusCode != http.StatusOK || getBody != "payload" {
		t.Fatalf("GET after failed PUT + late persist = %d body=%q, want 200 payload", getResp.StatusCode, getBody)
	}
}
