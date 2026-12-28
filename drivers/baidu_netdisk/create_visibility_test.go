package baidu_netdisk

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/drivers/base"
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
}

type recordedForm struct {
	Method string
	Path   string
	Rtype  string
	IsDir  string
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
	base.RestyClient = resty.New().SetTransport(m)
	requestRetryDelay = time.Millisecond
	t.Cleanup(func() {
		base.RestyClient = old
		requestRetryDelay = oldDelay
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

// Production sequence: Baidu create returns HTTP 504 with an HTML body.
// The driver must not treat that as success or return an object named ".".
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

func TestRequestCtxRejectsHTTP5xx(t *testing.T) {
	for _, status := range []int{502, 503, 504} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			m := newBaiduAPIMock()
			m.on("create", func(*http.Request) (int, string, string) {
				return status, "text/html", nginx504HTML
			})
			withBaiduMock(t, m)
			d := putDriver()
			_, err := d.create("/baidunetdisk/velero_k3s_pvc_backup/blob", 7, 0, "", `["d41d8cd98f00b204e9800998ecf8427e"]`, &File{}, 0, 0)
			if err == nil {
				t.Fatalf("create HTTP %d returned nil error", status)
			}
			if got := m.callCount("create"); got != 3 {
				t.Fatalf("create calls = %d, want 3 retries on HTTP %d", got, status)
			}
		})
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
		})
	}
}

func TestCreateRetries504ThenSucceedsWithOverwriteRtype(t *testing.T) {
	m := newBaiduAPIMock()
	var n atomic.Int64
	m.on("create", func(r *http.Request) (int, string, string) {
		if n.Add(1) == 1 {
			return 504, "text/html", nginx504HTML
		}
		path := r.Form.Get("path")
		name := path[strings.LastIndex(path, "/")+1:]
		return 200, "application/json", successCreateBody(path, name, 7)
	})
	withBaiduMock(t, m)
	obj, err := putDriver().PutRapid(context.Background(), dstDir(), hashedStream("xn106_blob", "payload"))
	if err != nil {
		t.Fatalf("PutRapid after retry: %v", err)
	}
	if obj.GetName() != "xn106_blob" {
		t.Fatalf("name = %q, want xn106_blob", obj.GetName())
	}
	if m.callCount("create") != 2 {
		t.Fatalf("create calls = %d, want 2", m.callCount("create"))
	}
	for i, f := range m.recorded() {
		if f.Method != "create" {
			continue
		}
		if f.Rtype != "3" {
			t.Fatalf("create[%d] rtype=%q, want 3 overwrite", i, f.Rtype)
		}
		if f.Path != "/baidunetdisk/velero_k3s_pvc_backup/xn106_blob" {
			t.Fatalf("create[%d] path=%q", i, f.Path)
		}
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
