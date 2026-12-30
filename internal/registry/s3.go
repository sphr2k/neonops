package registry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/endpointcreds"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"github.com/sphr2k/neonops/internal/neterr"
)

// UnavailableError means that object storage, or the endpoint for its credentials, could not be used.
type UnavailableError struct {
	Name string
	Err  error
}

// Error stays the same while the outage lasts.
func (e *UnavailableError) Error() string {
	var answer interface{ HTTPStatusCode() int }
	if !errors.As(e.Err, &answer) || answer.HTTPStatusCode() == 0 {
		return e.Name + ": " + neterr.Cause(e.Err)
	}
	text := fmt.Sprintf("%s: HTTP %d", e.Name, answer.HTTPStatusCode())
	var api smithy.APIError
	if errors.As(e.Err, &api) && api.ErrorCode() != "" {
		text += " " + api.ErrorCode()
	}
	return text
}

func (e *UnavailableError) Unwrap() error { return e.Err }

type S3Config struct {
	Endpoint, Region, Bucket, Prefix string
	Credentials                      aws.CredentialsProvider
}

type S3Objects struct {
	Client *s3.Client
	cfg    S3Config
}

// StaticCredentials never expire.
func StaticCredentials(accessKeyID, secretAccessKey string) aws.CredentialsProvider {
	return credentials.NewStaticCredentialsProvider(accessKeyID, secretAccessKey, "")
}

// EndpointCredentials loads credentials from an AWS container credentials endpoint and renews them before they expire.
func EndpointCredentials(url string, token func() (string, error)) aws.CredentialsProvider {
	cache := aws.NewCredentialsCache(endpointcreds.New(url, func(o *endpointcreds.Options) {
		o.HTTPClient = awshttp.NewBuildableClient().WithTimeout(30 * time.Second)
		o.AuthorizationTokenProvider = endpointcreds.TokenProviderFunc(token)
	}), func(o *aws.CredentialsCacheOptions) { o.ExpiryWindow = 5 * time.Minute })
	return aws.CredentialsProviderFunc(func(ctx context.Context) (aws.Credentials, error) {
		c, err := cache.Retrieve(ctx)
		if err != nil {
			err = &UnavailableError{"credentials endpoint " + url, err}
		}
		return c, err
	})
}

func NewS3(cfg S3Config) *S3Objects {
	return &S3Objects{cfg: cfg, Client: s3.New(s3.Options{
		BaseEndpoint: aws.String(cfg.Endpoint), Region: cfg.Region, UsePathStyle: true,
		Credentials:                cfg.Credentials,
		HTTPClient:                 awshttp.NewBuildableClient().WithTimeout(30 * time.Second),
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	})}
}

func status(err error) int {
	var re *awshttp.ResponseError
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	return 0
}

func (o *S3Objects) unavailable(err error) error {
	if credentials := (*UnavailableError)(nil); err == nil || errors.As(err, &credentials) {
		return err
	}
	return &UnavailableError{fmt.Sprintf("bucket %q at %s", o.cfg.Bucket, o.cfg.Endpoint), err}
}

func (o *S3Objects) Get(ctx context.Context, key string) ([]byte, string, error) {
	out, err := o.Client.GetObject(ctx, &s3.GetObjectInput{Bucket: &o.cfg.Bucket, Key: aws.String(o.cfg.Prefix + key)})
	if err != nil {
		// A missing bucket is also a 404 but must not look like a missing document.
		if status(err) == http.StatusNotFound && !strings.Contains(err.Error(), "NoSuchBucket") {
			return nil, "", ErrNotFound
		}
		return nil, "", o.unavailable(err)
	}
	defer func() { _ = out.Body.Close() }()
	body, err := io.ReadAll(out.Body)
	return body, aws.ToString(out.ETag), o.unavailable(err)
}

func (o *S3Objects) Put(ctx context.Context, key string, body []byte, ifMatch string) error {
	in := &s3.PutObjectInput{Bucket: &o.cfg.Bucket, Key: aws.String(o.cfg.Prefix + key), Body: bytes.NewReader(body), ContentType: aws.String("application/json")}
	if ifMatch == "" {
		in.IfNoneMatch = aws.String("*")
	} else {
		in.IfMatch = aws.String(ifMatch)
	}
	_, err := o.Client.PutObject(ctx, in)
	if s := status(err); s == http.StatusPreconditionFailed || s == http.StatusConflict {
		return ErrConflict
	}
	return o.unavailable(err)
}

func (o *S3Objects) List(ctx context.Context, prefix string, max int32) ([]string, error) {
	in := &s3.ListObjectsV2Input{Bucket: &o.cfg.Bucket, Prefix: aws.String(o.cfg.Prefix + prefix)}
	if max > 0 {
		in.MaxKeys = aws.Int32(max)
	}
	var keys []string
	for p := s3.NewListObjectsV2Paginator(o.Client, in); p.HasMorePages(); {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, o.unavailable(err)
		}
		for _, obj := range page.Contents {
			keys = append(keys, strings.TrimPrefix(aws.ToString(obj.Key), o.cfg.Prefix))
		}
		if max > 0 {
			break
		}
	}
	return keys, nil
}

// Delete removes one object. The batch call needs a checksum that not every S3 service accepts from this SDK.
func (o *S3Objects) Delete(ctx context.Context, key string) error {
	_, err := o.Client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &o.cfg.Bucket, Key: aws.String(o.cfg.Prefix + key)})
	return o.unavailable(err)
}
