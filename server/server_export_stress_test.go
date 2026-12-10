package server

import (
	"archive/zip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"heckel.io/ntfy/v2/model"
)

// TestServer_TopicExportConcurrent100k is an opt-in acceptance check for the export memory
// bound and concurrency requirement. Run it with:
//
//	NTFY_EXPORT_STRESS=1 go test ./server -run TestServer_TopicExportConcurrent100k -count=1 -v
//
// It uses the same process as the test client and server; the HTTP response is streamed to a
// temporary file instead of being buffered by httptest.ResponseRecorder.
func TestServer_TopicExportConcurrent100k(t *testing.T) {
	if os.Getenv("NTFY_EXPORT_STRESS") == "" {
		t.Skip("set NTFY_EXPORT_STRESS=1 to run the 100k-message export stress check")
	}

	const messageCount = 100_000
	const topic = "stress-export"
	const liveTopic = "stress-live"

	cfg := newTestConfig(t, "")
	cfg.VisitorRequestLimitBurst = 1_000_000
	cfg.VisitorRequestLimitReplenish = time.Hour
	s := newTestServer(t, cfg)

	start := time.Now().AddDate(0, -3, 0).Unix()
	end := time.Now().Unix()
	const batchSize = 1_000
	for offset := 0; offset < messageCount; offset += batchSize {
		n := min(batchSize, messageCount-offset)
		batch := make([]*model.Message, 0, n)
		for i := 0; i < n; i++ {
			idx := offset + i
			m := model.NewDefaultMessage(topic, fmt.Sprintf("stress message %06d %s", idx, strings.Repeat("x", 96)))
			m.ID = fmt.Sprintf("s%011d", idx)
			m.Title = fmt.Sprintf("Stress title %06d", idx)
			m.Priority = 1 + idx%5
			m.Tags = []string{"stress", "export"}
			m.Time = start + int64(idx)*(end-start)/messageCount
			m.Expires = time.Now().Add(365 * 24 * time.Hour).Unix()
			batch = append(batch, m)
		}
		require.NoError(t, s.messageCache.AddMessages(batch))
	}

	runtime.GC()
	debug.FreeOSMemory()

	ts := httptest.NewServer(http.HandlerFunc(s.handle))
	defer ts.Close()
	exportURL := fmt.Sprintf("%s/%s/export?start=%d&end=%d", ts.URL, topic, start, end)

	var maxHeapAlloc atomic.Uint64
	samplerStop := make(chan struct{})
	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		var stats runtime.MemStats
		for {
			select {
			case <-ticker.C:
				runtime.ReadMemStats(&stats)
				maxHeapAlloc.Store(max(maxHeapAlloc.Load(), stats.HeapAlloc))
			case <-samplerStop:
				return
			}
		}
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	exportFiles := make(chan *os.File, 2)

	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f, bytesWritten, err := downloadExportArchive(exportURL)
			if err != nil {
				errCh <- err
				return
			}
			t.Logf("export archive downloaded: %d bytes", bytesWritten)
			exportFiles <- f
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		client := &http.Client{Timeout: 30 * time.Second}
		for i := 0; i < 20; i++ {
			resp, err := client.Post(ts.URL+"/"+liveTopic, "text/plain", strings.NewReader(fmt.Sprintf("live publish %d", i)))
			if err != nil {
				errCh <- err
				return
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				errCh <- fmt.Errorf("live publish %d returned %d", i, resp.StatusCode)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()

	wg.Wait()
	close(exportFiles)
	close(errCh)
	close(samplerStop)
	<-samplerDone

	for err := range errCh {
		require.NoError(t, err)
	}

	hwmKB := readProcVmHWMKB(t)
	t.Logf("memory: VmHWM=%d MiB, max sampled HeapAlloc=%d MiB", hwmKB/1024, maxHeapAlloc.Load()/1024/1024)
	require.Less(t, hwmKB, int64(256*1024), "export process memory peak exceeded 256 MiB")

	for f := range exportFiles {
		archivePath := f.Name()
		defer os.Remove(archivePath)
		_, err := f.Seek(0, io.SeekStart)
		require.NoError(t, err)
		info, err := f.Stat()
		require.NoError(t, err)
		zr, err := zip.NewReader(f, info.Size())
		require.NoError(t, err)
		var messagesFile *zip.File
		for _, file := range zr.File {
			if file.Name == exportMessagesEntry {
				messagesFile = file
				break
			}
		}
		require.NotNil(t, messagesFile)
		rc, err := messagesFile.Open()
		require.NoError(t, err)
		count, err := countJSONArrayMessages(rc)
		require.NoError(t, err)
		require.NoError(t, rc.Close())
		require.Equal(t, messageCount, count)
		require.NoError(t, f.Close())
	}
}

func downloadExportArchive(exportURL string) (*os.File, int64, error) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, exportURL, nil)
	if err != nil {
		return nil, 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, 0, fmt.Errorf("export status %d: %s", resp.StatusCode, string(body))
	}
	f, err := os.CreateTemp(os.TempDir(), "ntfy-export-*.zip")
	if err != nil {
		return nil, 0, err
	}
	n, err := io.Copy(f, resp.Body)
	if err != nil {
		_ = f.Close()
		return nil, n, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return nil, n, err
	}
	return f, n, nil
}

func countJSONArrayMessages(r io.Reader) (int, error) {
	decoder := json.NewDecoder(r)
	token, err := decoder.Token()
	if err != nil {
		return 0, err
	}
	if delim, ok := token.(json.Delim); !ok || delim != '[' {
		return 0, fmt.Errorf("messages.json is not a JSON array")
	}
	count := 0
	for decoder.More() {
		var m model.Message
		if err := decoder.Decode(&m); err != nil {
			return count, err
		}
		count++
	}
	if _, err := decoder.Token(); err != nil {
		return count, err
	}
	return count, nil
}

func readProcVmHWMKB(t *testing.T) int64 {
	t.Helper()
	data, err := os.ReadFile("/proc/self/status")
	require.NoError(t, err)
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmHWM:") {
			fields := strings.Fields(line)
			value, err := strconv.ParseInt(fields[1], 10, 64)
			require.NoError(t, err)
			return value
		}
	}
	require.FailNow(t, "VmHWM not found")
	return 0
}
