package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	api "github.com/sphr2k/neonops/api/v1alpha1"
	"github.com/sphr2k/neonops/internal/controller"
	"github.com/sphr2k/neonops/internal/registry"
	"github.com/sphr2k/neonops/internal/upcall"
)

// The one tested component set.
const (
	storageImage = "ghcr.io/neondatabase/neon@sha256:7a4f124917bb929964b2d696d710f19584f80bb9bd51b2af4a6e2425434c761f"
	computeImage = "ghcr.io/neondatabase/compute-node-v16@sha256:b3e151661bd2ee11eb2843c8926001966cb23969227e9673c5f42fc3fbe14249"
)

// Release builds set both.
var version, sourceRevision = "development", "unknown"

func main() {
	var err error
	switch {
	case len(os.Args) == 2 && os.Args[1] == "--version":
		fmt.Println(version)
	case len(os.Args) == 2 && os.Args[1] == "--build-info":
		err = json.NewEncoder(os.Stdout).Encode(map[string]string{"name": "neonops", "version": version, "sourceRevision": sourceRevision})
	case len(os.Args) > 1 && os.Args[1] == "upload":
		err = upload(os.Args[2:])
	case len(os.Args) > 1 && os.Args[1] == "download":
		err = download(os.Args[2:])
	default:
		err = run()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	cfg := controller.Config{NewObjects: func(c registry.S3Config) registry.Objects { return registry.NewS3(c) }}
	flag.StringVar(&cfg.Images.Storage, "storage-image", storageImage, "Neon storage image")
	flag.StringVar(&cfg.Images.Compute, "compute-image", computeImage, "Neon PostgreSQL 16 compute image")
	flag.StringVar(&cfg.Images.Operator, "operator-image", os.Getenv("OPERATOR_IMAGE"), "this image, used to upload and download dumps")
	flag.StringVar(&cfg.UpcallURL, "upcall-url", "http://neonops-upcall.neonops-system.svc:8082", "URL at which pageservers reach this operator")
	flag.Parse()
	ctrl.SetLogger(zap.New())

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return err
	}
	if err := api.AddToScheme(scheme); err != nil {
		return err
	}
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme, HealthProbeBindAddress: ":8081", LeaderElection: true, LeaderElectionID: "neonops.sphr2k.io", LeaderElectionReleaseOnCancel: true,
		// Read Secrets and ServiceAccounts directly instead of caching all of the Kubernetes cluster, and claims
		// because a stale "not found" would look like a lost volume.
		Client: client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{&corev1.Secret{}, &corev1.ServiceAccount{}, &corev1.PersistentVolumeClaim{}}}},
	})
	if err != nil {
		return err
	}
	if err := (&controller.ClusterReconciler{Client: mgr.GetClient(), Config: cfg, Recorder: mgr.GetEventRecorder("neonops")}).SetupWithManager(mgr); err != nil {
		return err
	}
	if err := (&controller.DatabaseReconciler{Client: mgr.GetClient(), Config: cfg, Recorder: mgr.GetEventRecorder("neonops")}).SetupWithManager(mgr); err != nil {
		return err
	}
	if err := mgr.Add(&upcall.Server{Addr: ":8082", Lookup: func(ctx context.Context, key types.NamespacedName) (*upcall.Cluster, error) {
		return controller.LookupCluster(ctx, mgr.GetClient(), cfg, key)
	}}); err != nil {
		return err
	}
	if err := mgr.AddHealthzCheck("ping", healthz.Ping); err != nil {
		return err
	}
	return mgr.Start(ctrl.SetupSignalHandler())
}

func upload(args []string) error {
	fs := flag.NewFlagSet("upload", flag.ExitOnError)
	file, c := location(fs)
	_ = fs.Parse(args)
	f, err := os.Open(*file)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	key := c.Prefix + registry.DumpName(time.Now())
	_, err = transfermanager.New(registry.NewS3(*c).Client).UploadObject(context.Background(), &transfermanager.UploadObjectInput{Bucket: &c.Bucket, Key: aws.String(key), Body: f})
	if err == nil {
		fmt.Println("uploaded", key)
	}
	return err
}

// download fetches the newest dump, or the newest one uploaded up to a time.
func download(args []string) error {
	fs := flag.NewFlagSet("download", flag.ExitOnError)
	file, c := location(fs)
	until := time.Now()
	fs.Func("until", "ignore dumps after this RFC 3339 time", func(s string) (err error) {
		until, err = time.Parse(time.RFC3339, s)
		return err
	})
	_ = fs.Parse(args)
	ctx, s3 := context.Background(), registry.NewS3(*c)
	keys, err := s3.List(ctx, "", 0)
	if err != nil {
		return err
	}
	name := registry.NewestDump(keys, until)
	if name == "" {
		return fmt.Errorf("no dump in %s up to %s", c.Prefix, until.UTC().Format(time.RFC3339))
	}
	f, err := os.Create(*file)
	if err != nil {
		return err
	}
	if _, err := transfermanager.New(s3.Client).DownloadObject(ctx, &transfermanager.DownloadObjectInput{Bucket: &c.Bucket, Key: aws.String(c.Prefix + name), WriterAt: f}); err != nil {
		return err
	}
	fmt.Println("downloaded", c.Prefix+name)
	return f.Close()
}

// location defines the flags for a file and its place in S3. Credentials come from the environment.
func location(fs *flag.FlagSet) (*string, *registry.S3Config) {
	file := fs.String("file", "", "local file")
	c := &registry.S3Config{Credentials: registry.StaticCredentials(os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"))}
	if url := os.Getenv("AWS_CONTAINER_CREDENTIALS_FULL_URI"); url != "" {
		c.Credentials = registry.EndpointCredentials(url, func() (string, error) {
			token, err := os.ReadFile(os.Getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"))
			return string(token), err
		})
	}
	fs.StringVar(&c.Endpoint, "endpoint", "", "S3 endpoint")
	fs.StringVar(&c.Region, "region", "auto", "S3 region")
	fs.StringVar(&c.Bucket, "bucket", "", "S3 bucket")
	fs.StringVar(&c.Prefix, "prefix", "", "key prefix")
	return file, c
}
