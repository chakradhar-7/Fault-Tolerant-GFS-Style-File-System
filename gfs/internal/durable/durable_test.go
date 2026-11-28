package durable

import (
	"os"
	"path/filepath"
	"testing"
)

func TestModesSyncAndParse(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "f"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, name := range []string{"full", "fsync", "none"} {
		m, err := Parse(name)
		if err != nil || m.String() != name {
			t.Fatalf("parse %q: %v %v", name, m, err)
		}
		if _, err := f.WriteString("x"); err != nil {
			t.Fatal(err)
		}
		if err := m.Sync(f); err != nil {
			t.Fatalf("%s sync: %v", name, err)
		}
	}
	if _, err := Parse("bogus"); err == nil {
		t.Fatal("bogus mode accepted")
	}
}

// On macOS, BenchmarkSyncFull should be far slower than BenchmarkSyncFsync:
// F_FULLFSYNC waits for the drive to flush its cache, fsync(2) does not.
func benchmarkSync(b *testing.B, m Mode) {
	f, err := os.Create(filepath.Join(b.TempDir(), "f"))
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	buf := make([]byte, 1024)
	for i := 0; i < b.N; i++ {
		if _, err := f.WriteAt(buf, int64(i%64)*1024); err != nil {
			b.Fatal(err)
		}
		if err := m.Sync(f); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSyncFull(b *testing.B)  { benchmarkSync(b, Full) }
func BenchmarkSyncFsync(b *testing.B) { benchmarkSync(b, Fsync) }
