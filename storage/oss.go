package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

// ossSignKeys 是 OSS V1 签名需要纳入 CanonicalizedResource 的子资源白名单（仅使用到的部分）。
var ossSignKeys = map[string]bool{
	"uploads":    true,
	"uploadId":   true,
	"partNumber": true,
	"sequential": true,
	"callback":   true,
	"callback-var": true,
	"max-parts":  true,
	"part-number-marker": true,
}

type ossPart struct {
	PartNumber int    `xml:"PartNumber"`
	ETag       string `xml:"ETag"`
}

type completeMultipartUploadXML struct {
	XMLName xml.Name  `xml:"CompleteMultipartUpload"`
	Parts   []ossPart `xml:"Part"`
}

type ossServiceError struct {
	Status  int
	Code    string
	Message string
}

func (e *ossServiceError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("OSS %s：%s", e.Code, e.Message)
	}
	return fmt.Sprintf("OSS 请求失败（HTTP %d）：%s", e.Status, e.Message)
}

type ossErrorBody struct {
	XMLName xml.Name `xml:"Error"`
	Code    string   `xml:"Code"`
	Message string   `xml:"Message"`
}

type ossContext struct {
	client *http.Client
}

func newOSSContext() *ossContext {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = 90 * time.Second
	transport.IdleConnTimeout = 90 * time.Second
	transport.MaxIdleConnsPerHost = 4
	return &ossContext{
		client: &http.Client{
			Transport: transport,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func buildOSSCanonicalQuery(params map[string]string) string {
	keys := make([]string, 0, len(params))
	for key := range params {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		value := params[key]
		if value == "" {
			parts = append(parts, url.QueryEscape(key))
		} else {
			parts = append(parts, url.QueryEscape(key)+"="+strings.ReplaceAll(url.QueryEscape(value), "+", "%20"))
		}
	}
	return strings.Join(parts, "&")
}

func buildOSSSubResource(params map[string]string) string {
	keys := make([]string, 0, len(params))
	for key := range params {
		if ossSignKeys[key] {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		if params[key] == "" {
			parts = append(parts, key)
		} else {
			parts = append(parts, key+"="+params[key])
		}
	}
	return strings.Join(parts, "&")
}

// signedDo 使用 115 下发的 STS 临时凭据对 OSS 请求做 V1 签名。
func (o *ossContext) signedDo(
	ctx context.Context,
	cred *uploadTokenResp,
	method, bucket, object string,
	params map[string]string,
	extraHeaders map[string]string,
	contentType string,
	body io.Reader,
	contentLength int64,
) (int, []byte, http.Header, error) {
	parsed, err := url.Parse(cred.Endpoint)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return 0, nil, nil, errUpstream("115 返回的 OSS 上传地址无效")
	}
	host := parsed.Host
	if !strings.HasPrefix(strings.ToLower(host), strings.ToLower(bucket)+".") {
		host = bucket + "." + host
	}
	requestURL := &url.URL{
		Scheme:   parsed.Scheme,
		Host:     host,
		Path:     "/" + strings.TrimPrefix(object, "/"),
		RawQuery: buildOSSCanonicalQuery(params),
	}

	headers := map[string]string{
		"x-oss-security-token": cred.SecurityToken,
	}
	for key, value := range extraHeaders {
		if value != "" {
			headers[strings.ToLower(key)] = value
		}
	}
	date := time.Now().UTC().Format(http.TimeFormat)
	ossHeaderKeys := make([]string, 0)
	for key := range headers {
		if strings.HasPrefix(key, "x-oss-") {
			ossHeaderKeys = append(ossHeaderKeys, key)
		}
	}
	sort.Strings(ossHeaderKeys)
	canonicalHeaders := ""
	for _, key := range ossHeaderKeys {
		canonicalHeaders += key + ":" + headers[key] + "\n"
	}
	resource := "/" + bucket + "/" + strings.TrimPrefix(object, "/")
	if sub := buildOSSSubResource(params); sub != "" {
		resource += "?" + sub
	}
	stringToSign := strings.ToUpper(method) + "\n\n" + contentType + "\n" + date + "\n" + canonicalHeaders + resource
	mac := hmac.New(sha1.New, []byte(cred.AccessKeySecret))
	mac.Write([]byte(stringToSign))
	signature := base64.StdEncoding.EncodeToString(mac.Sum(nil))

	req, err := http.NewRequestWithContext(ctx, method, requestURL.String(), body)
	if err != nil {
		return 0, nil, nil, errUpstream("OSS 请求创建失败")
	}
	req.Host = host
	req.Header.Set("Date", date)
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Authorization", "OSS "+cred.AccessKeyID+":"+signature)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	if contentLength >= 0 {
		req.ContentLength = contentLength
	}
	resp, err := o.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return 0, nil, nil, err
		}
		return 0, nil, nil, errUpstream("OSS 上传请求失败")
	}
	defer resp.Body.Close()
	payload, readErr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if readErr != nil {
		return resp.StatusCode, nil, resp.Header, errUpstream("读取 OSS 响应失败")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var parsedErr ossErrorBody
		code := ""
		message := strings.TrimSpace(string(payload))
		if xml.Unmarshal(payload, &parsedErr) == nil && parsedErr.Code != "" {
			code = parsedErr.Code
			message = parsedErr.Message
		}
		return resp.StatusCode, payload, resp.Header, &ossServiceError{Status: resp.StatusCode, Code: code, Message: truncateText(message, 300)}
	}
	return resp.StatusCode, payload, resp.Header, nil
}

func encodeCallbackHeaders(callback callbackInfo) map[string]string {
	headers := map[string]string{}
	if callback.Callback != "" {
		headers["x-oss-callback"] = base64.StdEncoding.EncodeToString([]byte(callback.Callback))
		headers["x-oss-callback-var"] = base64.StdEncoding.EncodeToString([]byte(callback.CallbackVar))
	}
	return headers
}

func isOSSTokenExpired(err error) bool {
	var serviceErr *ossServiceError
	if errors.As(err, &serviceErr) {
		return serviceErr.Code == "SecurityTokenExpired" || serviceErr.Code == "InvalidAccessKeyId" || serviceErr.Code == "AccessDenied" && strings.Contains(strings.ToLower(serviceErr.Message), "expired")
	}
	return false
}

// validateCallbackBody 检查 115 回调响应，确认文件已经入库。
func validateCallbackBody(payload []byte) error {
	payload = bytes.TrimSpace(payload)
	if len(payload) == 0 {
		return nil
	}
	if payload[0] != '{' {
		return nil
	}
	var result struct {
		State   json.RawMessage `json:"state"`
		Code    json.RawMessage `json:"code"`
		Message string          `json:"message"`
	}
	if json.Unmarshal(payload, &result) != nil {
		return nil
	}
	state := strings.ToLower(rawScalar(result.State))
	code := rawScalar(result.Code)
	if (state == "false" || state == "0") || (code != "" && code != "0") {
		detail := strings.TrimSpace(result.Message)
		if detail == "" {
			detail = "115 上传回调返回失败"
		}
		return errUpstream("115 上传回调失败：" + truncateText(detail, 200))
	}
	return nil
}

func (o *ossContext) putObject(ctx context.Context, cred *uploadTokenResp, bucket, object string, body io.Reader, size int64, callback callbackInfo) error {
	status, payload, _, err := o.signedDo(ctx, cred, http.MethodPut, bucket, object, nil, encodeCallbackHeaders(callback), "application/octet-stream", body, size)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return errUpstream(fmt.Sprintf("OSS 单文件上传返回异常状态（HTTP %d）", status))
	}
	return validateCallbackBody(payload)
}

func (o *ossContext) initiateMultipart(ctx context.Context, cred *uploadTokenResp, bucket, object string) (string, error) {
	params := map[string]string{"uploads": "", "sequential": ""}
	_, payload, _, err := o.signedDo(ctx, cred, http.MethodPost, bucket, object, params, nil, "", nil, 0)
	if err != nil {
		return "", err
	}
	var result struct {
		XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
		Bucket   string   `xml:"Bucket"`
		Key      string   `xml:"Key"`
		UploadID string   `xml:"UploadId"`
	}
	if err := xml.Unmarshal(payload, &result); err != nil || result.UploadID == "" {
		return "", errUpstream("OSS 分片初始化响应格式异常")
	}
	return result.UploadID, nil
}

func (o *ossContext) uploadPart(ctx context.Context, cred *uploadTokenResp, bucket, object, uploadID string, partNumber int, body io.Reader, size int64) (string, error) {
	params := map[string]string{
		"partNumber": fmt.Sprintf("%d", partNumber),
		"uploadId":   uploadID,
	}
	_, _, headers, err := o.signedDo(ctx, cred, http.MethodPut, bucket, object, params, nil, "application/octet-stream", body, size)
	if err != nil {
		return "", err
	}
	etag := headers.Get("ETag")
	if etag == "" {
		etag = headers.Get("Etag")
	}
	if etag == "" {
		return "", errUpstream("OSS 分片上传未返回 ETag")
	}
	return etag, nil
}

func (o *ossContext) completeMultipart(ctx context.Context, cred *uploadTokenResp, bucket, object, uploadID string, parts []ossPart, callback callbackInfo) error {
	sort.Slice(parts, func(i, j int) bool { return parts[i].PartNumber < parts[j].PartNumber })
	body, err := xml.Marshal(completeMultipartUploadXML{Parts: parts})
	if err != nil {
		return errUpstream("OSS 合并请求编码失败")
	}
	params := map[string]string{"uploadId": uploadID}
	_, payload, _, err := o.signedDo(ctx, cred, http.MethodPost, bucket, object, params, encodeCallbackHeaders(callback), "application/xml", bytes.NewReader(body), int64(len(body)))
	if err != nil {
		return err
	}
	return validateCallbackBody(payload)
}

func isNoSuchUpload(err error) bool {
	var serviceErr *ossServiceError
	if errors.As(err, &serviceErr) {
		return serviceErr.Code == "NoSuchUpload"
	}
	return false
}
