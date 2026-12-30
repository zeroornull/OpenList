package baidu_netdisk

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

	"github.com/OpenListTeam/OpenList/v4/drivers/base"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/go-resty/resty/v2"
)

const (
	nginx504HTML = `<html>
<head><title>504 Gateway Time-out</title></head>
<body>
<center><h1>504 Gateway Time-out</h1></center>
<hr><center>nginx</center>
</body>
</html>`
	nginx502HTML = `<html><head><title>502 Bad Gateway</title></head><body>502 Bad Gateway</body></html>`
	nginx503HTML = `<html><head><title>503 Service Temporarily Unavailable</title></head><body>503</body></html>`
)

// baiduAPIMock intercepts pan.baidu.com API calls. Tests configure per-method
// handlers; unmatched methods return errno 0.
type baiduAPIMock struct {
	mu       sync.Mutex
	handlers map[string]func(*http.Request) (int, string, string) // status, content-type, body
	calls    map[string]*atomic.Int64
	forms    []recordedForm
	queries  []recordedQuery
}

type recordedForm struct {
	Method string
	Path   string
	Rtype  string
	IsDir  string
}

type recordedQuery struct {
	Method string
	Dir    string
	Order  string
	Desc   string
	Start  string
	Limit  string
}

func newBaiduAPIMock() *baiduAPIMock {
	return &baiduAPIMock{
		handlers: make(map[string]func(*http.Request) (int, string, string)),
		calls:    make(map[string]*atomic.Int64),
	}
}

func (m *baiduAPIMock) on(method string, h func(*http.Request) (int, string, string)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.handlers[method] = h
}

func (m *baiduAPIMock) callCount(method string) int64 {
	m.mu.Lock()
	c := m.calls[method]
	m.mu.Unlock()
	if c == nil {
		return 0
	}
	return c.Load()
}

func (m *baiduAPIMock) recorded() []recordedForm {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]recordedForm, len(m.forms))
	copy(out, m.forms)
	return out
}

func (m *baiduAPIMock) recordedQueries() []recordedQuery {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]recordedQuery, len(m.queries))
	copy(out, m.queries)
	return out
}

func (m *baiduAPIMock) RoundTrip(r *http.Request) (*http.Response, error) {
	_ = r.ParseForm()
	method := r.URL.Query().Get("method")
	if method == "" {
		method = r.Form.Get("method")
	}
	m.mu.Lock()
	if m.calls[method] == nil {
		m.calls[method] = &atomic.Int64{}
	}
	m.calls[method].Add(1)
	m.forms = append(m.forms, recordedForm{
		Method: method,
		Path:   r.Form.Get("path"),
		Rtype:  r.Form.Get("rtype"),
		IsDir:  r.Form.Get("isdir"),
	})
	if method == "list" {
		m.queries = append(m.queries, recordedQuery{
			Method: method,
			Dir:    r.URL.Query().Get("dir"),
			Order:  r.URL.Query().Get("order"),
			Desc:   r.URL.Query().Get("desc"),
			Start:  r.URL.Query().Get("start"),
			Limit:  r.URL.Query().Get("limit"),
		})
	}
	h := m.handlers[method]
	m.mu.Unlock()

	status, ctype, body := 200, "application/json", `{"errno":0}`
	if h != nil {
		status, ctype, body = h(r)
	} else {
		switch method {
		case "uinfo":
			body = `{"errno":0,"vip_type":0}`
		case "list":
			body = `{"errno":0,"list":[]}`
		}
	}
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{ctype}},
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    r,
	}, nil
}

func withBaiduMock(t *testing.T, m *baiduAPIMock) {
	t.Helper()
	old := base.RestyClient
	oldDelay := requestRetryDelay
	oldVerifyDelays := createVerifyDelays
	base.RestyClient = resty.New().SetTransport(m)
	requestRetryDelay = time.Millisecond
	createVerifyDelays = []time.Duration{5 * time.Millisecond, 10 * time.Millisecond}
	t.Cleanup(func() {
		base.RestyClient = old
		requestRetryDelay = oldDelay
		createVerifyDelays = oldVerifyDelays
	})
}

func putDriver() *BaiduNetdisk {
	d := testDriver(time.Second, time.Second, time.Second)
	d.AccessToken = "test-token"
	d.UploadThread = "1"
	d.uploadThread = 1
	d.UploadAPI = "https://d.pcs.baidu.com"
	return d
}

func hashedStream(name, content string) model.FileStreamer {
	sum := utils.GetMD5EncodeStr(content)
	return &stream.FileStream{
		Obj: &model.Object{
			Name:     name,
			Size:     int64(len(content)),
			Modified: time.Now(),
			Ctime:    time.Now(),
			HashInfo: utils.NewHashInfo(utils.MD5, sum),
		},
		Reader: strings.NewReader(content),
	}
}

func dstDir() model.Obj {
	return &model.Object{Name: "velero", Path: "/baidunetdisk/velero_k3s_pvc_backup", IsFolder: true}
}

func successCreateBody(path, name string, size int64) string {
	b, _ := json.Marshal(map[string]any{
		"errno":           0,
		"fs_id":           123456789,
		"path":            path,
		"server_filename": name,
		"size":            size,
		"isdir":           0,
		"ctime":           time.Now().Unix(),
		"mtime":           time.Now().Unix(),
	})
	return string(b)
}

func listBody(files ...map[string]any) string {
	if files == nil {
		files = []map[string]any{}
	}
	b, _ := json.Marshal(map[string]any{
		"errno": 0,
		"list":  files,
	})
	return string(b)
}

// Production sequence: Baidu create returns HTTP 504 with an HTML body and the
// file is not present in the parent directory. The driver must not treat that
// as success, must not return an object named ".", and must not blindly send a
// second create.
func TestPutRapidCreate504HTMLMustFail(t *testing.T) {
	m := newBaiduAPIMock()
	m.on("create", func(*http.Request) (int, string, string) {
		return 504, "text/html", nginx504HTML
	})
	withBaiduMock(t, m)
	d := putDriver()

	obj, err := d.PutRapid(context.Background(), dstDir(), hashedStream("xn106_blob", "payload"))
	if err == nil {
		name, path, size := "", "", int64(0)
		if obj != nil {
			name, path, size = obj.GetName(), obj.GetPath(), obj.GetSize()
		}
		t.Fatalf("PutRapid succeeded after create 504: name=%q path=%q size=%d (production bug: silent success, fileToObj uses path.Base(\"\")=\".\")", name, path, size)
	}
	if obj != nil {
		t.Fatalf("PutRapid returned object on error: name=%q path=%q", obj.GetName(), obj.GetPath())
	}
	if got := m.callCount("create"); got != 1 {
		t.Fatalf("create calls = %d, want 1 (verify-before-retry must not blindly resend create)", got)
	}
	if got := m.callCount("list"); got != 2 {
		t.Fatalf("verify list calls = %d, want 2 polls", got)
	}
}

func TestParseAPIErrorHTMLAndEmptyBodies(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"empty", ""},
		{"html 504", nginx504HTML},
		{"plain text", "error code: 504"},
		{"whitespace", "   \n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := parseAPIError("https://pan.baidu.com/rest/2.0/xpan/file", []byte(c.body))
			if e == nil {
				t.Fatalf("parseAPIError(%q) = nil; non-JSON/empty bodies must not be treated as errno 0 success", c.body)
			}
		})
	}
}

// Non-create read calls (such as list) still retry 3 times on HTTP 5xx.
func TestRequestCtxRetriesHTTP5xxForReadCalls(t *testing.T) {
	for _, status := range []int{502, 503, 504} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			m := newBaiduAPIMock()
			m.on("list", func(*http.Request) (int, string, string) {
				return status, "text/html", nginx504HTML
			})
			withBaiduMock(t, m)
			d := putDriver()
			_, err := d.listRecent(context.Background(), "/baidunetdisk/velero_k3s_pvc_backup", 50)
			if err == nil {
				t.Fatalf("list HTTP %d returned nil error", status)
			}
			if got := m.callCount("list"); got != 3 {
				t.Fatalf("list calls = %d, want 3 retries on HTTP %d", got, status)
			}
		})
	}
}

// Create calls do NOT blindly retry on HTTP 5xx; they send 1 create and verify
// the parent directory before returning the error.
func TestCreateDoesNotBlindRetryHTTP5xx(t *testing.T) {
	for _, status := range []int{502, 503, 504} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			m := newBaiduAPIMock()
			m.on("create", func(*http.Request) (int, string, string) {
				return status, "text/html", nginx504HTML
			})
			withBaiduMock(t, m)
			d := putDriver()
			_, err := d.create(context.Background(), "/baidunetdisk/velero_k3s_pvc_backup/blob", 7, 0, "", `["d41d8cd98f00b204e9800998ecf8427e"]`, &File{}, 0, 0, createVerifyOpts{singleSlice: true})
			if err == nil {
				t.Fatalf("create HTTP %d returned nil error", status)
			}
			if got := m.callCount("create"); got != 1 {
				t.Fatalf("create calls = %d, want 1 (no blind retry on HTTP %d)", got, status)
			}
			if got := m.callCount("list"); got != 2 {
				t.Fatalf("list verify calls = %d, want 2", got)
			}
		})
	}
}

// Approach A core case: create returns 504, Baidu actually persisted the file,
// and parent directory list(order=time, desc=1) returns it -> adopt real record
// WITHOUT sending a 2nd create.
func TestCreate504AdoptedViaListWithoutSecondCreate(t *testing.T) {
	m := newBaiduAPIMock()
	targetPath := "/baidunetdisk/velero_k3s_pvc_backup/xn106_blob"
	payload := "payload"
	payloadMD5 := utils.GetMD5EncodeStr(payload)

	var listPoll atomic.Int64
	m.on("create", func(*http.Request) (int, string, string) {
		return 504, "text/html", nginx504HTML
	})
	m.on("list", func(*http.Request) (int, string, string) {
		// Appear on the 2nd poll to exercise multi-poll backoff.
		if listPoll.Add(1) == 1 {
			return 200, "application/json", listBody()
		}
		return 200, "application/json", listBody(map[string]any{
			"fs_id":           987654321,
			"path":            targetPath,
			"server_filename": "xn106_blob",
			"size":            len(payload),
			"isdir":           0,
			"md5":             payloadMD5,
			"server_mtime":    time.Now().Unix(),
		})
	})
	withBaiduMock(t, m)

	obj, err := putDriver().PutRapid(context.Background(), dstDir(), hashedStream("xn106_blob", payload))
	if err != nil {
		t.Fatalf("PutRapid should have adopted verified file after 504, got err: %v", err)
	}
	if obj.GetName() != "xn106_blob" || obj.GetPath() != targetPath || obj.GetID() != "987654321" || obj.GetSize() != int64(len(payload)) {
		t.Fatalf("adopted obj mismatch: id=%q name=%q path=%q size=%d", obj.GetID(), obj.GetName(), obj.GetPath(), obj.GetSize())
	}
	if got := m.callCount("create"); got != 1 {
		t.Fatalf("create calls = %d, want 1 (must not send 2nd create when file is verified)", got)
	}
	if got := m.callCount("list"); got != 2 {
		t.Fatalf("list calls = %d, want 2", got)
	}
	queries := m.recordedQueries()
	if len(queries) == 0 {
		t.Fatal("no list queries recorded")
	}
	q := queries[0]
	if q.Dir != "/baidunetdisk/velero_k3s_pvc_backup" || q.Order != "time" || q.Desc != "1" || q.Start != "0" {
		t.Fatalf("unexpected verify list query: %+v", q)
	}
}

// Overwrite safety: create returns 504 while an OLD version of the same path
// (e.g. kopia.maintenance) already exists in the parent directory. Must NOT be
// mistaken for success.
func TestCreate504DoesNotAdoptOldVersionOfSamePath(t *testing.T) {
	targetPath := "/baidunetdisk/velero_k3s_pvc_backup/kopia.maintenance"
	payload := "new-maint-payload"
	newMD5 := utils.GetMD5EncodeStr(payload)
	oldMD5 := utils.GetMD5EncodeStr("old-maint-payload")
	now := time.Now().Unix()

	cases := []struct {
		name  string
		entry map[string]any
	}{
		{
			name: "older server_mtime same size",
			entry: map[string]any{
				"fs_id":           111,
				"path":            targetPath,
				"server_filename": "kopia.maintenance",
				"size":            len(payload),
				"isdir":           0,
				"md5":             oldMD5,
				"server_mtime":    now - 300,
			},
		},
		{
			name: "same-second server_mtime but old md5",
			entry: map[string]any{
				"fs_id":           112,
				"path":            targetPath,
				"server_filename": "kopia.maintenance",
				"size":            len(payload),
				"isdir":           0,
				"md5":             oldMD5,
				"server_mtime":    now,
			},
		},
		{
			name: "same-second server_mtime no md5 but old local_mtime",
			entry: map[string]any{
				"fs_id":           113,
				"path":            targetPath,
				"server_filename": "kopia.maintenance",
				"size":            len(payload),
				"isdir":           0,
				"server_mtime":    now,
				"local_mtime":     now - 600,
			},
		},
		{
			name: "missing server_mtime and no md5",
			entry: map[string]any{
				"fs_id":           114,
				"path":            targetPath,
				"server_filename": "kopia.maintenance",
				"size":            len(payload),
				"isdir":           0,
			},
		},
		{
			name: "different size",
			entry: map[string]any{
				"fs_id":           115,
				"path":            targetPath,
				"server_filename": "kopia.maintenance",
				"size":            len(payload) + 10,
				"isdir":           0,
				"md5":             newMD5,
				"server_mtime":    now,
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := newBaiduAPIMock()
			m.on("create", func(*http.Request) (int, string, string) {
				return 504, "text/html", nginx504HTML
			})
			m.on("list", func(*http.Request) (int, string, string) {
				return 200, "application/json", listBody(c.entry)
			})
			withBaiduMock(t, m)

			s := &stream.FileStream{
				Obj: &model.Object{
					Name:     "kopia.maintenance",
					Size:     int64(len(payload)),
					Modified: time.Unix(now, 0),
					Ctime:    time.Unix(now, 0),
					HashInfo: utils.NewHashInfo(utils.MD5, newMD5),
				},
				Reader: strings.NewReader(payload),
			}
			obj, err := putDriver().PutRapid(context.Background(), dstDir(), s)
			if err == nil {
				t.Fatalf("adopted stale/mismatched entry %+v as success: obj=%+v", c.entry, obj)
			}
			if got := m.callCount("create"); got != 1 {
				t.Fatalf("create calls = %d, want 1", got)
			}
		})
	}
}

// If the verification list call itself fails (e.g. 504), create must return an
// error and not treat the upload as successful.
func TestCreate504VerifyListFailsReturnsError(t *testing.T) {
	m := newBaiduAPIMock()
	m.on("create", func(*http.Request) (int, string, string) {
		return 504, "text/html", nginx504HTML
	})
	m.on("list", func(*http.Request) (int, string, string) {
		return 504, "text/html", nginx504HTML
	})
	withBaiduMock(t, m)

	obj, err := putDriver().PutRapid(context.Background(), dstDir(), hashedStream("xn106_blob", "payload"))
	if err == nil {
		t.Fatalf("expected error when both create and verify list return 504, got obj=%+v", obj)
	}
	if got := m.callCount("create"); got != 1 {
		t.Fatalf("create calls = %d, want 1", got)
	}
	if got := m.callCount("list"); got == 0 {
		t.Fatal("expected verify list to be attempted")
	}
}

// HTTP 200 with incomplete JSON metadata also triggers verify-before-fail:
// if the file actually landed on Baidu, adopt it; otherwise fail.
func TestCreate200IncompleteAdoptedViaList(t *testing.T) {
	m := newBaiduAPIMock()
	targetPath := "/baidunetdisk/velero_k3s_pvc_backup/xn106_blob"
	payload := "payload"
	m.on("create", func(*http.Request) (int, string, string) {
		return 200, "application/json", `{"errno":0,"fs_id":0,"path":"","server_filename":"","size":0}`
	})
	m.on("list", func(*http.Request) (int, string, string) {
		return 200, "application/json", listBody(map[string]any{
			"fs_id":           555666,
			"path":            targetPath,
			"server_filename": "xn106_blob",
			"size":            len(payload),
			"isdir":           0,
			"md5":             utils.GetMD5EncodeStr(payload),
			"server_mtime":    time.Now().Unix(),
		})
	})
	withBaiduMock(t, m)

	obj, err := putDriver().PutRapid(context.Background(), dstDir(), hashedStream("xn106_blob", payload))
	if err != nil {
		t.Fatalf("expected adoption of verified file after incomplete 200, got: %v", err)
	}
	if obj.GetID() != "555666" || obj.GetName() != "xn106_blob" {
		t.Fatalf("unexpected obj: id=%q name=%q", obj.GetID(), obj.GetName())
	}
	if got := m.callCount("create"); got != 1 {
		t.Fatalf("create calls = %d, want 1", got)
	}
}

// Full Put (precreate -> uploadSlice -> create) adopts via list when create 504s.
func TestPutFullUploadCreate504AdoptedViaList(t *testing.T) {
	oldConf := conf.Conf
	conf.Conf = conf.DefaultConfig(t.TempDir())
	conf.Conf.TempDir = t.TempDir()
	t.Cleanup(func() { conf.Conf = oldConf })

	pcs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"md5":"ok"}`))
	}))
	t.Cleanup(pcs.Close)

	targetPath := "/baidunetdisk/velero_k3s_pvc_backup/full_blob"
	payload := "full-upload-payload"
	m := newBaiduAPIMock()
	m.on("precreate", func(*http.Request) (int, string, string) {
		return 200, "application/json", `{"errno":0,"return_type":1,"uploadid":"up-42","block_list":[0]}`
	})
	m.on("create", func(*http.Request) (int, string, string) {
		return 504, "text/html", nginx504HTML
	})
	m.on("list", func(*http.Request) (int, string, string) {
		return 200, "application/json", listBody(map[string]any{
			"fs_id":           777888,
			"path":            targetPath,
			"server_filename": "full_blob",
			"size":            len(payload),
			"isdir":           0,
			"md5":             utils.GetMD5EncodeStr(payload),
			"server_mtime":    time.Now().Unix(),
		})
	})
	withBaiduMock(t, m)

	d := putDriver()
	d.UploadAPI = pcs.URL
	d.UseDynamicUploadAPI = false

	// Stream without precomputed MD5 so Put skips PutRapid and runs full upload.
	s := &stream.FileStream{
		Obj: &model.Object{
			Name:     "full_blob",
			Size:     int64(len(payload)),
			Modified: time.Now(),
			Ctime:    time.Now(),
		},
		Reader: strings.NewReader(payload),
	}
	obj, err := d.Put(context.Background(), dstDir(), s, func(float64) {})
	if err != nil {
		t.Fatalf("Put failed despite file appearing in verify list: %v", err)
	}
	if obj.GetID() != "777888" || obj.GetName() != "full_blob" {
		t.Fatalf("unexpected obj: id=%q name=%q", obj.GetID(), obj.GetName())
	}
	if got := m.callCount("create"); got != 1 {
		t.Fatalf("create calls = %d, want 1", got)
	}
}

func TestPutRapidRejectsBadCreateBodies(t *testing.T) {
	cases := []struct {
		name   string
		status int
		ctype  string
		body   string
	}{
		{"504 html", 504, "text/html", nginx504HTML},
		{"502 html", 502, "text/html", nginx502HTML},
		{"503 html", 503, "text/html", nginx503HTML},
		{"504 plain", 504, "text/plain", "error code: 504"},
		{"200 empty", 200, "application/json", ""},
		{"200 html", 200, "text/html", nginx504HTML},
		{"200 incomplete", 200, "application/json", `{"errno":0,"fs_id":0,"path":"","server_filename":"","size":0}`},
		{"200 missing name", 200, "application/json", `{"errno":0,"fs_id":99,"path":"/baidunetdisk/velero_k3s_pvc_backup/xn106_blob","server_filename":"","size":7}`},
		{"200 path mismatch", 200, "application/json", `{"errno":0,"fs_id":99,"path":"/other/xn106_blob","server_filename":"xn106_blob","size":7}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := newBaiduAPIMock()
			m.on("create", func(*http.Request) (int, string, string) {
				return c.status, c.ctype, c.body
			})
			withBaiduMock(t, m)
			obj, err := putDriver().PutRapid(context.Background(), dstDir(), hashedStream("xn106_blob", "payload"))
			if err == nil {
				name := ""
				if obj != nil {
					name = obj.GetName()
				}
				t.Fatalf("PutRapid succeeded: name=%q", name)
			}
			if obj != nil && (obj.GetName() == "." || obj.GetName() == "") {
				t.Fatalf("PutRapid returned invalid object name %q", obj.GetName())
			}
			if got := m.callCount("create"); got != 1 {
				t.Fatalf("create calls = %d, want 1", got)
			}
		})
	}
}

// Approach C: create concurrency limit is enforced per storage instance.
func TestCreateConcurrencyLimitEnforced(t *testing.T) {
	const limit = 2
	const total = 8

	var inFlight atomic.Int64
	var maxInFlight atomic.Int64

	m := newBaiduAPIMock()
	m.on("create", func(r *http.Request) (int, string, string) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
		inFlight.Add(-1)

		p := r.Form.Get("path")
		name := p[strings.LastIndex(p, "/")+1:]
		return 200, "application/json", successCreateBody(p, name, 7)
	})
	withBaiduMock(t, m)

	d := putDriver()
	d.CreateConcurrency = limit

	var wg sync.WaitGroup
	errCh := make(chan error, total)
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := "blob_" + string(rune('a'+i))
			_, err := d.PutRapid(context.Background(), dstDir(), hashedStream(name, "payload"))
			if err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent create failed: %v", err)
	}
	if got := maxInFlight.Load(); got > limit {
		t.Fatalf("max in-flight creates = %d, exceeds limit %d", got, limit)
	}
	if got := maxInFlight.Load(); got < limit {
		t.Fatalf("max in-flight creates = %d, expected concurrency to reach %d", got, limit)
	}
}

// Waiting for a create concurrency slot respects context cancellation.
func TestCreateConcurrencyRespectsContextCancel(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})

	m := newBaiduAPIMock()
	m.on("create", func(r *http.Request) (int, string, string) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		p := r.Form.Get("path")
		name := p[strings.LastIndex(p, "/")+1:]
		return 200, "application/json", successCreateBody(p, name, 7)
	})
	withBaiduMock(t, m)

	d := putDriver()
	d.CreateConcurrency = 1

	done := make(chan error, 1)
	go func() {
		_, err := d.PutRapid(context.Background(), dstDir(), hashedStream("first", "payload"))
		done <- err
	}()
	<-entered

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := d.PutRapid(ctx, dstDir(), hashedStream("second", "payload"))
	if err == nil {
		t.Fatal("expected context error while waiting for create slot")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("first create failed: %v", err)
	}
}

// Interaction with rate-limit cooldown: explicit 31034 is NOT ambiguous, so
// create still waits on the cooldown breaker, probes/retries, and succeeds
// without calling verify list or deadlocking with the create semaphore.
func TestCreateRateLimit31034RetriesThroughCooldownWithSemaphore(t *testing.T) {
	var createN atomic.Int64
	m := newBaiduAPIMock()
	m.on("create", func(r *http.Request) (int, string, string) {
		if createN.Add(1) == 1 {
			return 200, "application/json", `{"errno":31034}`
		}
		p := r.Form.Get("path")
		name := p[strings.LastIndex(p, "/")+1:]
		return 200, "application/json", successCreateBody(p, name, 7)
	})
	withBaiduMock(t, m)

	d := testDriver(20*time.Millisecond, 100*time.Millisecond, time.Second)
	d.AccessToken = "test-token"
	d.CreateConcurrency = 2

	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := "rl_blob_" + string(rune('a'+i))
			obj, err := d.PutRapid(context.Background(), dstDir(), hashedStream(name, "payload"))
			if err != nil {
				errCh <- err
				return
			}
			if obj.GetName() != name {
				errCh <- io.ErrUnexpectedEOF
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("create with 31034 cooldown failed: %v", err)
	}
	if got := m.callCount("list"); got != 0 {
		t.Fatalf("verify list calls = %d, want 0 for explicit 31034 rate limit", got)
	}
	if got := m.callCount("create"); got < 5 {
		t.Fatalf("create calls = %d, want >= 5 (1 rate-limited + 4 succeeded)", got)
	}
}

func TestPrecreateReturnType2IncompleteRejected(t *testing.T) {
	m := newBaiduAPIMock()
	m.on("precreate", func(*http.Request) (int, string, string) {
		return 200, "application/json", `{"errno":0,"return_type":2,"info":{"fs_id":0,"path":"","server_filename":"","size":0}}`
	})
	withBaiduMock(t, m)
	_, err := putDriver().precreate(context.Background(), "/baidunetdisk/velero_k3s_pvc_backup/blob", 7, `["d41d8cd98f00b204e9800998ecf8427e"]`, "d41d8cd98f00b204e9800998ecf8427e", "d41d8cd98f00b204e9800998ecf8427e", 0, 0)
	if err == nil {
		t.Fatal("precreate return_type=2 with empty metadata succeeded")
	}
}

func TestPrecreateEmptyUploadIDRejected(t *testing.T) {
	m := newBaiduAPIMock()
	m.on("precreate", func(*http.Request) (int, string, string) {
		return 200, "application/json", `{"errno":0,"return_type":1,"uploadid":"","block_list":[0]}`
	})
	withBaiduMock(t, m)
	_, err := putDriver().precreate(context.Background(), "/p/blob", 7, `["aa"]`, "aa", "bb", 0, 0)
	if err == nil {
		t.Fatal("precreate with empty uploadid succeeded")
	}
}

func TestClassifyAPIResponse(t *testing.T) {
	if err := classifyAPIResponse("u", 504, []byte(nginx504HTML)); err == nil {
		t.Fatal("HTTP 504 HTML classified as success")
	}
	if err := classifyAPIResponse("u", 200, []byte(`{"errno":0,"list":[]}`)); err != nil {
		t.Fatalf("valid success classified as error: %v", err)
	}
	if err := classifyAPIResponse("u", 200, []byte("error code: 504")); err == nil {
		t.Fatal("HTTP 200 plain 504 body classified as success")
	}
}

func TestPutRapidSuccessReturnsRequestedName(t *testing.T) {
	m := newBaiduAPIMock()
	m.on("create", func(r *http.Request) (int, string, string) {
		path := r.Form.Get("path")
		name := path[strings.LastIndex(path, "/")+1:]
		return 200, "application/json", successCreateBody(path, name, 7)
	})
	withBaiduMock(t, m)
	obj, err := putDriver().PutRapid(context.Background(), dstDir(), hashedStream("xn106_blob", "payload"))
	if err != nil {
		t.Fatal(err)
	}
	if obj.GetName() != "xn106_blob" || obj.GetPath() != "/baidunetdisk/velero_k3s_pvc_backup/xn106_blob" {
		t.Fatalf("obj name=%q path=%q", obj.GetName(), obj.GetPath())
	}
}
