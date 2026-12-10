package kube

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"

type Client struct {
	server string
	token  string
	client *http.Client
}

type kubeconfigFile struct {
	CurrentContext string `yaml:"current-context"`
	Clusters       []struct {
		Name    string `yaml:"name"`
		Cluster struct {
			Server                   string `yaml:"server"`
			CertificateAuthority     string `yaml:"certificate-authority"`
			CertificateAuthorityData string `yaml:"certificate-authority-data"`
			InsecureSkipTLSVerify    bool   `yaml:"insecure-skip-tls-verify"`
		} `yaml:"cluster"`
	} `yaml:"clusters"`
	Contexts []struct {
		Name    string `yaml:"name"`
		Context struct {
			Cluster string `yaml:"cluster"`
			User    string `yaml:"user"`
		} `yaml:"context"`
	} `yaml:"contexts"`
	Users []struct {
		Name string `yaml:"name"`
		User struct {
			Token                 string `yaml:"token"`
			TokenFile             string `yaml:"tokenFile"`
			ClientCertificate     string `yaml:"client-certificate"`
			ClientKey             string `yaml:"client-key"`
			ClientCertificateData string `yaml:"client-certificate-data"`
			ClientKeyData         string `yaml:"client-key-data"`
		} `yaml:"user"`
	} `yaml:"users"`
}

func newHTTPClient(tlsConfig *tls.Config) *http.Client {
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		TLSClientConfig:     tlsConfig,
		MaxIdleConns:        200,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	}
	return &http.Client{Transport: transport}
}

func InCluster() bool {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return false
	}
	if _, err := os.Stat(filepath.Join(serviceAccountDir, "token")); err != nil {
		return false
	}
	return true
}

func loadInClusterClient() (*Client, error) {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	tokenRaw, err := os.ReadFile(filepath.Join(serviceAccountDir, "token"))
	if err != nil {
		return nil, fmt.Errorf("read service account token: %w", err)
	}
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	caData, err := os.ReadFile(filepath.Join(serviceAccountDir, "ca.crt"))
	if err == nil && len(caData) > 0 {
		if !roots.AppendCertsFromPEM(caData) {
			return nil, fmt.Errorf("service account ca.crt is invalid")
		}
	}
	server := "https://" + host + ":" + port
	return &Client{
		server: server,
		token:  strings.TrimSpace(string(tokenRaw)),
		client: newHTTPClient(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}),
	}, nil
}

func resolvePath(baseDir, value string) string {
	if value == "" || filepath.IsAbs(value) {
		return value
	}
	return filepath.Join(baseDir, value)
}

func dataOrFile(dataValue, fileValue, baseDir string) ([]byte, error) {
	if dataValue != "" {
		return base64.StdEncoding.DecodeString(dataValue)
	}
	if fileValue != "" {
		return os.ReadFile(resolvePath(baseDir, fileValue))
	}
	return nil, nil
}

func loadKubeconfigClient(kubeconfigPath string) (*Client, error) {
	data, err := os.ReadFile(kubeconfigPath)
	if err != nil {
		return nil, err
	}
	var file kubeconfigFile
	if err := yaml.Unmarshal(data, &file); err != nil {
		return nil, err
	}
	contextName := file.CurrentContext
	if contextName == "" && len(file.Contexts) > 0 {
		contextName = file.Contexts[0].Name
	}
	clusterName := ""
	userName := ""
	for _, item := range file.Contexts {
		if item.Name == contextName {
			clusterName = item.Context.Cluster
			userName = item.Context.User
			break
		}
	}
	if clusterName == "" && len(file.Clusters) > 0 {
		clusterName = file.Clusters[0].Name
	}
	if userName == "" && len(file.Users) > 0 {
		userName = file.Users[0].Name
	}
	clusterIndex := -1
	userIndex := -1
	for i, item := range file.Clusters {
		if item.Name == clusterName {
			clusterIndex = i
			break
		}
	}
	for i, item := range file.Users {
		if item.Name == userName {
			userIndex = i
			break
		}
	}
	if clusterIndex < 0 || file.Clusters[clusterIndex].Cluster.Server == "" {
		return nil, fmt.Errorf("kubeconfig cluster is missing")
	}
	baseDir := filepath.Dir(kubeconfigPath)
	cluster := file.Clusters[clusterIndex].Cluster
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	caData, err := dataOrFile(cluster.CertificateAuthorityData, cluster.CertificateAuthority, baseDir)
	if err != nil {
		return nil, err
	}
	if len(caData) > 0 && !roots.AppendCertsFromPEM(caData) {
		return nil, fmt.Errorf("kubeconfig certificate authority is invalid")
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
	if cluster.InsecureSkipTLSVerify {
		tlsConfig.InsecureSkipVerify = true
		tlsConfig.RootCAs = nil
	}
	token := ""
	if userIndex >= 0 {
		user := file.Users[userIndex].User
		token = strings.TrimSpace(user.Token)
		if token == "" && user.TokenFile != "" {
			if raw, err := os.ReadFile(resolvePath(baseDir, user.TokenFile)); err == nil {
				token = strings.TrimSpace(string(raw))
			}
		}
		certData, certErr := dataOrFile(user.ClientCertificateData, user.ClientCertificate, baseDir)
		keyData, keyErr := dataOrFile(user.ClientKeyData, user.ClientKey, baseDir)
		if certErr != nil {
			return nil, certErr
		}
		if keyErr != nil {
			return nil, keyErr
		}
		if len(certData) > 0 && len(keyData) > 0 {
			certificate, err := tls.X509KeyPair(certData, keyData)
			if err != nil {
				return nil, err
			}
			tlsConfig.Certificates = []tls.Certificate{certificate}
		}
	}
	return &Client{
		server: strings.TrimRight(cluster.Server, "/"),
		token:  token,
		client: newHTTPClient(tlsConfig),
	}, nil
}

func Load(kubeconfigPath string) (*Client, error) {
	if kubeconfigPath != "" {
		return loadKubeconfigClient(kubeconfigPath)
	}
	if InCluster() {
		return loadInClusterClient()
	}
	if env := os.Getenv("KUBECONFIG"); env != "" {
		return loadKubeconfigClient(env)
	}
	home, err := os.UserHomeDir()
	if err == nil {
		defaultPath := filepath.Join(home, ".kube", "config")
		if _, statErr := os.Stat(defaultPath); statErr == nil {
			return loadKubeconfigClient(defaultPath)
		}
	}
	return nil, fmt.Errorf("no kubeconfig configured and not running in-cluster")
}

func (c *Client) Server() string { return c.server }

func (c *Client) DoRequest(ctx context.Context, path string, query url.Values) (*http.Response, error) {
	endpoint := c.server + path
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, "GET", endpoint, nil)
	if err != nil {
		return nil, err
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()
		msg := strings.TrimSpace(string(body))
		if msg == "" {
			msg = resp.Status
		}
		return nil, fmt.Errorf("kubernetes api status %d: %s", resp.StatusCode, msg)
	}
	return resp, nil
}

func (c *Client) GetJSON(ctx context.Context, path string, target interface{}) error {
	resp, err := c.DoRequest(ctx, path, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(target)
}

func (c *Client) GetJSONQuery(ctx context.Context, path string, query url.Values, target interface{}) error {
	resp, err := c.DoRequest(ctx, path, query)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(target)
}
