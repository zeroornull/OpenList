package baidu_netdisk

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	stdpath "path"
	"strconv"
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

type faultMode int

const (
	faultNone faultMode = iota
	fault504AfterCreate
	fault200IncompleteAfterCreate
	faultDropConnAfterCreate
	faultSwallow504
)

type realBaiduFaultProxy struct {
	server *httptest.Server

	mu             sync.Mutex
	mode           faultMode
	createCalls    atomic.Int64
	listCalls      atomic.Int64
	lastRealFsID   int64
	lastCreateDur  time.Duration
	lastRealStatus int
}

func newRealBaiduFaultProxy(t *testing.T) *realBaiduFaultProxy {
	t.Helper()
	p := &realBaiduFaultProxy{}
	p.server = httptest.NewServer(http.HandlerFunc(p.handle))
	t.Cleanup(p.server.Close)
	return p
}

func (p *realBaiduFaultProxy) setMode(m faultMode) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = m
	p.createCalls.Store(0)
	p.listCalls.Store(0)
	p.lastRealFsID = 0
	p.lastCreateDur = 0
	p.lastRealStatus = 0
}

func (p *realBaiduFaultProxy) getMode() faultMode {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.mode
}

func (p *realBaiduFaultProxy) handle(w http.ResponseWriter, r *http.Request) {
	method := r.URL.Query().Get("method")
	if method == "create" {
		p.createCalls.Add(1)
	} else if method == "list" {
		p.listCalls.Add(1)
	}

	mode := p.getMode()
	if method == "create" && mode == faultSwallow504 {
		// Do NOT forward create to Baidu at all.
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusGatewayTimeout)
		_, _ = w.Write([]byte(nginx504HTML))
		return
	}

	// Forward to real pan.baidu.com
	reqBody, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	targetURL := "https://pan.baidu.com" + r.URL.RequestURI()
	upReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, bytes.NewReader(reqBody))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	for k, vals := range r.Header {
		if strings.EqualFold(k, "Host") || strings.EqualFold(k, "Accept-Encoding") {
			continue
		}
		for _, v := range vals {
			upReq.Header.Add(k, v)
		}
	}
	start := time.Now()
	resp, err := http.DefaultTransport.RoundTrip(upReq)
	dur := time.Since(start)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	if method == "create" {
		var f File
		_ = json.Unmarshal(respBody, &f)
		p.mu.Lock()
		p.lastRealFsID = f.FsId
		p.lastCreateDur = dur
		p.lastRealStatus = resp.StatusCode
		p.mu.Unlock()

		switch mode {
		case fault504AfterCreate:
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusGatewayTimeout)
			_, _ = w.Write([]byte(nginx504HTML))
			return
		case fault200IncompleteAfterCreate:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"errno":0,"fs_id":0,"path":"","server_filename":"","size":0}`))
			return
		case faultDropConnAfterCreate:
			if hj, ok := w.(http.Hijacker); ok {
				conn, _, err := hj.Hijack()
				if err == nil {
					_ = conn.Close()
					return
				}
			}
			w.WriteHeader(http.StatusGatewayTimeout)
			return
		}
	}

	for k, vals := range resp.Header {
		if strings.EqualFold(k, "Content-Length") {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)
}

type panProxyTransport struct {
	proxyURL *url.URL
	base     http.RoundTripper
}

func (t *panProxyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host == "pan.baidu.com" {
		r2 := r.Clone(r.Context())
		r2.URL.Scheme = t.proxyURL.Scheme
		r2.URL.Host = t.proxyURL.Host
		r2.Host = t.proxyURL.Host
		return t.base.RoundTrip(r2)
	}
	return t.base.RoundTrip(r)
}

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

func newRealStream(name string, data []byte, mod time.Time) model.FileStreamer {
	return &stream.FileStream{
		Obj: &model.Object{
			Name:     name,
			Size:     int64(len(data)),
			Modified: mod,
			Ctime:    mod,
		},
		Reader: bytes.NewReader(data),
	}
}

// TestRealBaidu504VerifyBeforeRetry runs against the real Baidu Netdisk API
// through a local fault-injection reverse proxy. Skipped unless
// BAIDU_REAL_TEST=1 and BAIDU_REAL_ACCESS_TOKEN are set.
//
// SAFETY: Never refreshes tokens (UseOnlineAPI=false, RefreshToken=""), never
// logs tokens, and operates only inside /openlist-504test-20261230 (outside all
// backup paths), cleaning up on exit.
func TestRealBaidu504VerifyBeforeRetry(t *testing.T) {
	if os.Getenv("BAIDU_REAL_TEST") != "1" {
		t.Skip("set BAIDU_REAL_TEST=1 and BAIDU_REAL_ACCESS_TOKEN to run real Baidu integration test")
	}
	token := os.Getenv("BAIDU_REAL_ACCESS_TOKEN")
	if token == "" {
		t.Skip("BAIDU_REAL_ACCESS_TOKEN is empty")
	}

	oldConf := conf.Conf
	conf.Conf = conf.DefaultConfig(t.TempDir())
	conf.Conf.TempDir = t.TempDir()
	t.Cleanup(func() { conf.Conf = oldConf })

	proxy := newRealBaiduFaultProxy(t)
	proxyURL, err := url.Parse(proxy.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	oldResty := base.RestyClient
	base.RestyClient = resty.New().
		SetTransport(&panProxyTransport{proxyURL: proxyURL, base: http.DefaultTransport}).
		SetHeader("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/87.0.4280.88 Safari/537.36")
	t.Cleanup(func() { base.RestyClient = oldResty })

	d := &BaiduNetdisk{
		Addition: Addition{
			AccessToken:         token,
			RefreshToken:        "", // NEVER trigger refresh
			UseOnlineAPI:        false,
			ClientID:            "",
			ClientSecret:        "",
			UploadThread:        "2",
			UploadAPI:           UPLOAD_FALLBACK_API,
			UseDynamicUploadAPI: false,
			CreateConcurrency:   3,
		},
	}
	ctx := context.Background()
	if err := d.Init(ctx); err != nil {
		t.Fatalf("Init (uinfo) failed (token may be expired; NOT refreshing): %v", err)
	}
	t.Logf("Real Baidu Init OK: vipType=%d createConcurrency=%d", d.vipType, d.CreateConcurrency)

	testDirPath := "/openlist-504test-20261230"
	rootObj := &model.Object{Name: "", Path: "/", IsFolder: true}
	_, err = d.MakeDir(ctx, rootObj, "openlist-504test-20261230")
	if err != nil {
		t.Logf("MakeDir %s returned (may already exist): %v", testDirPath, err)
	}
	testDir := &model.Object{Name: "openlist-504test-20261230", Path: testDirPath, IsFolder: true}
	t.Cleanup(func() {
		proxy.setMode(faultNone)
		if err := d.Remove(context.Background(), testDir); err != nil {
			t.Logf("cleanup Remove(%s) err: %v", testDirPath, err)
		} else {
			t.Logf("cleanup Remove(%s) OK", testDirPath)
		}
	})

	// 2a. Real list(order=time, desc=1) field format verification
	t.Run("RealListFieldFormats", func(t *testing.T) {
		proxy.setMode(faultNone)
		data := randomBytes(t, 512)
		expectedMD5 := utils.GetMD5EncodeStr(string(data))
		mod := time.Now().Truncate(time.Second)
		uploadStart := time.Now()
		obj, err := d.Put(ctx, testDir, newRealStream("format_check.bin", data, mod), func(float64) {})
		if err != nil {
			t.Fatalf("Put format_check.bin failed: %v", err)
		}
		files, err := d.listRecent(ctx, testDirPath, 50)
		if err != nil {
			t.Fatalf("listRecent failed: %v", err)
		}
		var found *File
		for i := range files {
			if files[i].Path == stdpath.Join(testDirPath, "format_check.bin") {
				found = &files[i]
				break
			}
		}
		if found == nil {
			t.Fatalf("format_check.bin not found in listRecent (got %d entries)", len(files))
		}
		_, hexErr := hex.DecodeString(found.Md5)
		t.Logf("REAL LIST ENTRY: fs_id=%d path=%q server_filename=%q size=%d isdir=%d server_mtime=%d server_ctime=%d local_mtime=%d md5=%q plainHex=%v decrypted=%q expectedMD5=%q md5Matches=%v",
			found.FsId, found.Path, found.ServerFilename, found.Size, found.Isdir,
			found.ServerMtime, found.ServerCtime, found.LocalMtime,
			found.Md5, hexErr == nil, DecryptMd5(found.Md5), expectedMD5, md5Matches(found.Md5, expectedMD5))
		spec := createVerifySpec{
			path:          stdpath.Join(testDirPath, "format_check.bin"),
			size:          int64(len(data)),
			isdir:         0,
			contentMd5:    expectedMD5,
			singleSlice:   true,
			localMtime:    mod.Unix(),
			minServerTime: uploadStart.Unix() - createVerifyClockSkew,
		}
		if !matchesCreatedFile(spec, *found) {
			t.Fatalf("matchesCreatedFile returned false for real Baidu list entry! spec=%+v file=%+v", spec, *found)
		}
		if obj.GetID() != strconv.FormatInt(found.FsId, 10) {
			t.Fatalf("Put fs_id=%s != list fs_id=%d", obj.GetID(), found.FsId)
		}
	})

	// 2b. Fault-injection proxy: 504 HTML, 200 incomplete JSON, dropped connection
	faultCases := []struct {
		name string
		mode faultMode
	}{
		{"504_html", fault504AfterCreate},
		{"200_incomplete", fault200IncompleteAfterCreate},
		{"drop_conn", faultDropConnAfterCreate},
	}
	for _, fc := range faultCases {
		t.Run("Fault_"+fc.name, func(t *testing.T) {
			proxy.setMode(fc.mode)
			name := "fault_" + fc.name + ".bin"
			data := randomBytes(t, 1024)
			mod := time.Now().Truncate(time.Second)
			t0 := time.Now()
			obj, err := d.Put(ctx, testDir, newRealStream(name, data, mod), func(float64) {})
			totalDur := time.Since(t0)
			if err != nil {
				t.Fatalf("Put under %s failed instead of adopting via list: %v", fc.name, err)
			}
			proxy.mu.Lock()
			realFsID := proxy.lastRealFsID
			createDur := proxy.lastCreateDur
			proxy.mu.Unlock()
			t.Logf("FAULT %s ADOPTED: fs_id=%s (real=%d) createCalls=%d listCalls=%d realCreateDur=%s totalPutDur=%s",
				fc.name, obj.GetID(), realFsID, proxy.createCalls.Load(), proxy.listCalls.Load(),
				createDur.Round(time.Millisecond), totalDur.Round(time.Millisecond))
			if got := proxy.createCalls.Load(); got != 1 {
				t.Fatalf("createCalls = %d, want 1", got)
			}
			if got := proxy.listCalls.Load(); got < 1 {
				t.Fatalf("listCalls = %d, want >= 1", got)
			}
			if obj.GetID() != strconv.FormatInt(realFsID, 10) {
				t.Fatalf("adopted fs_id=%s, want real fs_id=%d", obj.GetID(), realFsID)
			}
		})
	}

	// 2c. Overwrite safety: v1 -> v2 (504 after real create -> adopt v2) -> v3 (swallow 504 -> must NOT adopt v2)
	t.Run("OverwriteSafety", func(t *testing.T) {
		name := "overwrite_test.bin"
		proxy.setMode(faultNone)
		v1Data := randomBytes(t, 128)
		v1Mod := time.Now().Add(-10 * time.Second).Truncate(time.Second)
		v1Obj, err := d.Put(ctx, testDir, newRealStream(name, v1Data, v1Mod), func(float64) {})
		if err != nil {
			t.Fatalf("v1 Put failed: %v", err)
		}
		t.Logf("v1 uploaded: fs_id=%s size=%d", v1Obj.GetID(), v1Obj.GetSize())

		time.Sleep(2 * time.Second)

		// v2: real create succeeds on Baidu, proxy returns 504 -> must adopt v2
		proxy.setMode(fault504AfterCreate)
		v2Data := randomBytes(t, 256)
		v2Mod := time.Now().Truncate(time.Second)
		v2Obj, err := d.Put(ctx, testDir, newRealStream(name, v2Data, v2Mod), func(float64) {})
		if err != nil {
			t.Fatalf("v2 Put under 504 failed: %v", err)
		}
		proxy.mu.Lock()
		v2RealFsID := proxy.lastRealFsID
		proxy.mu.Unlock()
		t.Logf("v2 adopted after 504: fs_id=%s (real=%d) size=%d createCalls=%d listCalls=%d",
			v2Obj.GetID(), v2RealFsID, v2Obj.GetSize(), proxy.createCalls.Load(), proxy.listCalls.Load())
		if v2Obj.GetSize() != 256 || v2Obj.GetID() != strconv.FormatInt(v2RealFsID, 10) {
			t.Fatalf("v2 mismatch: id=%s size=%d, want id=%d size=256", v2Obj.GetID(), v2Obj.GetSize(), v2RealFsID)
		}
		if proxy.createCalls.Load() != 1 {
			t.Fatalf("v2 createCalls=%d, want 1", proxy.createCalls.Load())
		}

		time.Sleep(2 * time.Second)

		// v3: SAME size (256) as v2, different content, proxy swallows create (never hits Baidu) -> must FAIL, NOT adopt v2!
		proxy.setMode(faultSwallow504)
		v3Data := randomBytes(t, 256)
		v3Mod := time.Now().Truncate(time.Second)
		v3Obj, err := d.Put(ctx, testDir, newRealStream(name, v3Data, v3Mod), func(float64) {})
		if err == nil {
			t.Fatalf("v3 Put with swallowed create FALSELY ADOPTED old v2: obj=%+v", v3Obj)
		}
		if proxy.createCalls.Load() != 1 {
			t.Fatalf("v3 createCalls=%d, want 1", proxy.createCalls.Load())
		}
		t.Logf("v3 swallowed 504 properly rejected (did not adopt v2): err=%v listCalls=%d", err, proxy.listCalls.Load())
	})

	// 2d. Multi-slice file (> 4MB slice size) under 504 after real create
	t.Run("MultiSlice504Adoption", func(t *testing.T) {
		oldPartSize := d.CustomUploadPartSize
		d.CustomUploadPartSize = 4 * utils.MB // forces 2 slices for 4MB+64KB
		t.Cleanup(func() { d.CustomUploadPartSize = oldPartSize })

		proxy.setMode(fault504AfterCreate)
		name := "multislice_504.bin"
		size := int(4*utils.MB + 64*utils.KB)
		data := randomBytes(t, size)
		mod := time.Now().Truncate(time.Second)
		t0 := time.Now()
		obj, err := d.Put(ctx, testDir, newRealStream(name, data, mod), func(float64) {})
		dur := time.Since(t0)
		if err != nil {
			t.Fatalf("MultiSlice Put under 504 failed: %v", err)
		}
		proxy.mu.Lock()
		realFsID := proxy.lastRealFsID
		createDur := proxy.lastCreateDur
		proxy.mu.Unlock()
		multiCreateCalls := proxy.createCalls.Load()
		// Also inspect the real list entry for multi-slice md5 format
		proxy.setMode(faultNone)
		files, _ := d.listRecent(ctx, testDirPath, 50)
		for _, f := range files {
			if f.Path == stdpath.Join(testDirPath, name) {
				t.Logf("MULTI-SLICE LIST ENTRY: fs_id=%d size=%d server_mtime=%d local_mtime=%d md5=%q",
					f.FsId, f.Size, f.ServerMtime, f.LocalMtime, f.Md5)
			}
		}
		t.Logf("MULTI-SLICE ADOPTED: fs_id=%s (real=%d) size=%d createCalls=%d realCreateDur=%s totalDur=%s",
			obj.GetID(), realFsID, obj.GetSize(), multiCreateCalls,
			createDur.Round(time.Millisecond), dur.Round(time.Millisecond))
		if obj.GetID() != strconv.FormatInt(realFsID, 10) || obj.GetSize() != int64(size) {
			t.Fatalf("multi-slice mismatch: id=%s size=%d, want id=%d size=%d", obj.GetID(), obj.GetSize(), realFsID, size)
		}
	})
}
