package op

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
)

// mismatchDriver returns whatever object the test configures, including the
// production Baidu 504 result: name=".", path="", size=0, err=nil.
type mismatchDriver struct {
	*lagDriver
	ret model.Obj
	err error
}

func (d *mismatchDriver) Put(_ context.Context, _ model.Obj, _ model.FileStreamer, _ driver.UpdateProgress) (model.Obj, error) {
	return d.ret, d.err
}

func TestPutRejectsDotNameFromDriver(t *testing.T) {
	base := newLagDriver(t)
	d := &mismatchDriver{
		lagDriver: base,
		ret: &model.Object{
			Name: ".",
			Path: "",
			Size: 0,
		},
	}
	file := &stream.FileStream{
		Obj:    &model.Object{Name: "xn106_blob", Size: 7, Modified: time.Now()},
		Reader: strings.NewReader("payload"),
	}
	err := Put(context.Background(), d, "/dir", file, nil)
	if err == nil {
		t.Fatal("op.Put succeeded after driver returned name=\".\" path=\"\" size=0")
	}
	if _, ok := getPending(Key(d, "/dir/"), "."); ok {
		t.Fatal("pending recorded under \".\" after mismatched put")
	}
	if _, ok := getPending(Key(d, "/dir/"), "xn106_blob"); ok {
		t.Fatal("pending recorded for requested name even though Put should have failed")
	}
	if _, err := getFile(d, "xn106_blob"); err == nil {
		t.Fatal("Get succeeded for blob that was never registered under its real name")
	}
}

func TestPutRejectsEmptyAndMismatchedNames(t *testing.T) {
	cases := []struct {
		name string
		obj  model.Obj
	}{
		{"empty name", &model.Object{Name: "", Path: "/dir/xn106_blob", Size: 7}},
		{"dot name", &model.Object{Name: ".", Path: "", Size: 0}},
		{"dotdot name", &model.Object{Name: "..", Path: "/dir/..", Size: 0}},
		{"other name", &model.Object{Name: "other.bin", Path: "/dir/other.bin", Size: 7}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			base := newLagDriver(t)
			d := &mismatchDriver{lagDriver: base, ret: c.obj}
			file := &stream.FileStream{
				Obj:    &model.Object{Name: "xn106_blob", Size: 7, Modified: time.Now()},
				Reader: strings.NewReader("payload"),
			}
			if err := Put(context.Background(), d, "/dir", file, nil); err == nil {
				t.Fatalf("op.Put succeeded with returned name %q", c.obj.GetName())
			}
			if _, ok := getPending(Key(d, "/dir/"), c.obj.GetName()); ok {
				t.Fatalf("pending recorded under returned name %q", c.obj.GetName())
			}
			if _, ok := getPending(Key(d, "/dir/"), "xn106_blob"); ok {
				t.Fatal("pending recorded under requested name after failed put")
			}
		})
	}
}

func TestPutSuccessRecordsPendingUnderRequestedName(t *testing.T) {
	d := newLagDriver(t)
	d.setHidden("xn106_blob", true)
	putFile(t, d, "xn106_blob")
	if _, ok := getPending(Key(d, "/dir/"), "xn106_blob"); !ok {
		t.Fatal("pending missing for requested name after successful put")
	}
	if _, err := getFile(d, "xn106_blob"); err != nil {
		t.Fatalf("get after put: %v", err)
	}
}

func TestPutDriverErrorLeavesPendingClean(t *testing.T) {
	base := newLagDriver(t)
	d := &mismatchDriver{lagDriver: base, err: context.DeadlineExceeded}
	file := &stream.FileStream{
		Obj:    &model.Object{Name: "xn106_blob", Size: 7, Modified: time.Now()},
		Reader: strings.NewReader("payload"),
	}
	if err := Put(context.Background(), d, "/dir", file, nil); err == nil {
		t.Fatal("want driver error")
	}
	if _, ok := getPending(Key(d, "/dir/"), "xn106_blob"); ok {
		t.Fatal("pending recorded after driver error")
	}
	if _, ok := getPending(Key(d, "/dir/"), "."); ok {
		t.Fatal("pending recorded under . after driver error")
	}
}

func TestOpPutFailureInvalidatesParentDirCache(t *testing.T) {
	base := newLagDriver(t)
	d := &mismatchDriver{
		lagDriver: base,
		err:       errors.New("http 504 gateway timeout"),
	}
	ctx := context.Background()
	dirKey := Key(d, "/dir")
	// Prime the 30-minute dirCache with a listing that does NOT contain "late_blob".
	Cache.dirCache.SetWithTTL(dirKey, newDirectoryCache([]model.Obj{&model.Object{Name: "existing", Size: 3}}), 30*time.Minute)

	file := &stream.FileStream{
		Obj:    &model.Object{Name: "late_blob", Size: 7, Modified: time.Now(), Ctime: time.Now()},
		Reader: strings.NewReader("payload"),
	}
	if err := Put(ctx, d, "/dir", file, nil); err == nil {
		t.Fatal("op.Put succeeded, want error")
	}
	if _, ok := Cache.dirCache.Get(dirKey); ok {
		t.Fatal("dirCache was not invalidated after failed Put")
	}
	if _, ok := getPending(Key(d, "/dir/"), "late_blob"); ok {
		t.Fatal("failed Put must not leave a pending entry")
	}

	// Backend finishes persisting late_blob asynchronously; next Get must re-list
	// and return it immediately without waiting 30 minutes for TTL.
	base.mu.Lock()
	base.files["/dir"] = append(base.files["/dir"], "late_blob")
	base.mu.Unlock()

	got, err := Get(ctx, d, "/dir/late_blob")
	if err != nil {
		t.Fatalf("Get after failed Put + async backend persist failed: %v", err)
	}
	if got.GetName() != "late_blob" {
		t.Fatalf("unexpected obj: name=%q size=%d", got.GetName(), got.GetSize())
	}
}
