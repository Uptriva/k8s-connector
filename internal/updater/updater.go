package updater

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Enabled       bool
	Repo          string
	BinaryName    string
	IntervalHours int
}

type ghRelease struct {
	TagName string `json:"tag_name"`
	Assets  []struct {
		Name               string `json:"name"`
		BrowserDownloadURL string `json:"browser_download_url"`
	} `json:"assets"`
}

func compareVersions(a, b string) int {
	pa := strings.Split(strings.TrimPrefix(strings.TrimSpace(a), "v"), ".")
	pb := strings.Split(strings.TrimPrefix(strings.TrimSpace(b), "v"), ".")
	for i := 0; i < 3; i++ {
		va, vb := 0, 0
		if i < len(pa) {
			va, _ = strconv.Atoi(strings.TrimRight(pa[i], "-+"))
		}
		if i < len(pb) {
			vb, _ = strconv.Atoi(strings.TrimRight(pb[i], "-+"))
		}
		if va != vb {
			if va < vb {
				return -1
			}
			return 1
		}
	}
	return 0
}

func httpClient() *http.Client {
	return &http.Client{
		Timeout: 60 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("too many redirects")
			}
			return nil
		},
	}
}

func fetchLatestRelease(ctx context.Context, repo string) (*ghRelease, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("https://api.github.com/repos/%s/releases/latest", repo), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "uptriva-connector-updater")
	res, err := httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil, fmt.Errorf("github api returned %d", res.StatusCode)
	}
	var release ghRelease
	if err := json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&release); err != nil {
		return nil, err
	}
	return &release, nil
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func assetURL(release *ghRelease, name string) string {
	for _, asset := range release.Assets {
		if asset.Name == name {
			return asset.BrowserDownloadURL
		}
	}
	return ""
}

func expectedChecksum(ctx context.Context, release *ghRelease, assetName string) (string, error) {
	url := assetURL(release, "checksums.txt")
	if url == "" {
		return "", fmt.Errorf("release has no checksums.txt")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "uptriva-connector-updater")
	res, err := httpClient().Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return "", fmt.Errorf("checksums download returned %d", res.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(body), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[1] == assetName {
			return fields[0], nil
		}
	}
	return "", fmt.Errorf("no checksum entry for %s", assetName)
}

func currentBinaryPath() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	return exe, nil
}

func downloadAndVerify(ctx context.Context, release *ghRelease, binaryName string) (string, error) {
	assetName := fmt.Sprintf("%s-%s-%s", binaryName, runtime.GOOS, runtime.GOARCH)
	url := assetURL(release, assetName)
	if url == "" {
		return "", fmt.Errorf("release %s has no asset %s", release.TagName, assetName)
	}
	want, err := expectedChecksum(ctx, release, assetName)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "uptriva-connector-updater")
	res, err := httpClient().Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return "", fmt.Errorf("binary download returned %d", res.StatusCode)
	}
	binPath, err := currentBinaryPath()
	if err != nil {
		return "", err
	}
	tmpPath := binPath + ".new"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0755)
	if err != nil {
		return "", fmt.Errorf("cannot write beside binary (read-only install?): %w", err)
	}
	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(f, h), res.Body); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return "", err
	}
	f.Close()
	if got := hex.EncodeToString(h.Sum(nil)); got != want {
		os.Remove(tmpPath)
		return "", fmt.Errorf("checksum mismatch: expected %s got %s", want, got)
	}
	return tmpPath, nil
}

func installUpdate(tmpPath string) error {
	binPath, err := currentBinaryPath()
	if err != nil {
		return err
	}
	backupPath := binPath + ".bak"
	os.Remove(backupPath)
	if _, err := os.Stat(binPath); err == nil {
		if err := os.Rename(binPath, backupPath); err != nil {
			return fmt.Errorf("backup rename failed: %w", err)
		}
	}
	if err := os.Rename(tmpPath, binPath); err != nil {
		os.Rename(backupPath, binPath)
		return fmt.Errorf("replace failed: %w", err)
	}
	if err := os.WriteFile(binPath+".update-pending", []byte("0"), 0644); err != nil {
		os.Remove(binPath)
		os.Rename(backupPath, binPath)
		return fmt.Errorf("marker write failed, rolled back: %w", err)
	}
	return nil
}

func CheckPendingUpdate() {
	binPath, err := currentBinaryPath()
	if err != nil {
		return
	}
	markerPath := binPath + ".update-pending"
	data, err := os.ReadFile(markerPath)
	if err != nil {
		return
	}
	attempts, _ := strconv.Atoi(strings.TrimSpace(string(data)))
	if attempts >= 2 {
		backupPath := binPath + ".bak"
		if _, err := os.Stat(backupPath); err == nil {
			if err := os.Rename(backupPath, binPath); err == nil {
				os.Remove(markerPath)
				log.Printf("[update] rollback: restored previous binary after repeated failed starts")
				os.Exit(1)
			}
		}
		os.Remove(markerPath)
		return
	}
	_ = os.WriteFile(markerPath, []byte(strconv.Itoa(attempts+1)), 0644)
}

func ConfirmUpdate() {
	binPath, err := currentBinaryPath()
	if err != nil {
		return
	}
	if _, err := os.Stat(binPath + ".update-pending"); err != nil {
		return
	}
	os.Remove(binPath + ".update-pending")
	os.Remove(binPath + ".bak")
	log.Printf("[update] update confirmed healthy, previous binary removed")
}

func checkOnce(parent context.Context, cfg Config, currentVersion string) {
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	release, err := fetchLatestRelease(ctx, cfg.Repo)
	if err != nil {
		log.Printf("[update] release check failed: %v", err)
		return
	}
	if release.TagName == "" || compareVersions(release.TagName, currentVersion) <= 0 {
		return
	}
	log.Printf("[update] new version %s available (current %s), downloading", release.TagName, currentVersion)
	tmpPath, err := downloadAndVerify(ctx, release, cfg.BinaryName)
	if err != nil {
		log.Printf("[update] download failed: %v", err)
		return
	}
	if err := installUpdate(tmpPath); err != nil {
		os.Remove(tmpPath)
		log.Printf("[update] install failed: %v", err)
		return
	}
	log.Printf("[update] installed %s, restarting", release.TagName)
	os.Exit(0)
}

func Start(ctx context.Context, cfg Config, currentVersion string) {
	if !cfg.Enabled {
		return
	}
	if currentVersion == "" || currentVersion == "dev" {
		log.Printf("[update] self-update disabled for dev builds")
		return
	}
	if cfg.IntervalHours <= 0 {
		cfg.IntervalHours = 6
	}
	go func() {
		checkOnce(ctx, cfg, currentVersion)
		ticker := time.NewTicker(time.Duration(cfg.IntervalHours) * time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				checkOnce(ctx, cfg, currentVersion)
			}
		}
	}()
	log.Printf("[update] self-update enabled (repo %s, every %dh)", cfg.Repo, cfg.IntervalHours)
}
