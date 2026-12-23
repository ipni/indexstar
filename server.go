package main

import (
	"bytes"
	"context"
	"embed"
	"fmt"
	"net"
	"net/http"
	"strings"
	"text/template"
	"time"

	logging "github.com/ipfs/go-log/v2"
	"github.com/ipni/go-libipni/pcache"
	"github.com/ipni/indexstar/metrics"
	"github.com/mercari/go-circuitbreaker"
	"github.com/urfave/cli/v2"
)

var (
	log = logging.Logger("indexstar/mux")

	//go:embed *.html
	webUI embed.FS
)

const (
	configArg                   = "config"
	listenArg                   = "listen"
	metricsArg                  = "metrics"
	backendsArg                 = "backends"
	cascadeBackendsArg          = "cascadeBackends"
	dhBackendsArg               = "dhBackends"
	providersBackendsArg        = "providersBackends"
	adStatusBackendsArg         = "adStatusBackends"
	translateNonStreamingArg    = "translateNonStreaming"
	detailedProvidersMetricsArg = "detailedProvidersMetrics"
	homepageURLArg              = "homepageURL"
)

type serverInterface interface {
	Serve() <-chan error
	Reload(c *cli.Context) error
	GetCfgBase() string
}

type server struct {
	ctx                   context.Context
	httpClient            http.Client
	listener              net.Listener
	metricsListener       net.Listener
	cfgBase               string
	backends              []Backend
	translateNonStreaming bool

	indexPage            []byte
	indexPageCompileTime time.Time
	pcache               *pcache.ProviderCache
	pcounts              *ProviderMap

	detailedProvidersMetrics bool
}

// findBackend is a regular backend, for find requests that are not double
// hashed
type findBackend struct {
	Backend
}

// caskadeBackend is a marker for caskade backends
type caskadeBackend struct {
	Backend
}

type dhBackend struct {
	Backend
}

type providersBackend struct {
	Backend
}

// adStatusBackend is the ingest API of an indexer, asked for advertisement
// status only
type adStatusBackend struct {
	Backend
}

// servesFind reports whether find requests go to the backend: double hashed
// ones if encrypted, regular ones otherwise.
func servesFind(b Backend, encrypted bool) bool {
	switch b.(type) {
	case dhBackend:
		return encrypted
	case findBackend, caskadeBackend:
		return !encrypted
	default:
		return false
	}
}

func NewServer(c *cli.Context) (serverInterface, error) {
	var lc net.ListenConfig

	mb, err := lc.Listen(c.Context, "tcp", c.String(metricsArg))
	if err != nil {
		return nil, err
	}
	defer func() {
		if mb != nil {
			mb.Close()
		}
	}()

	servers := c.StringSlice(backendsArg)
	cascadeServers := c.StringSlice(cascadeBackendsArg)
	dhServers := c.StringSlice(dhBackendsArg)
	providersServers := c.StringSlice(providersBackendsArg)
	adStatusServers := c.StringSlice(adStatusBackendsArg)
	pCounts := NewProviderMap(config.Server.TopProviderCardinality)

	if len(servers) == 0 {
		if !c.IsSet(configArg) {
			return nil, fmt.Errorf("no backends specified")
		}
		servers, err = Load(c.String(configArg))
		if err != nil {
			return nil, fmt.Errorf("could not load backends from config: %w", err)
		}
	}

	backends, err := loadBackends(servers, cascadeServers, dhServers, providersServers, adStatusServers)
	if err != nil {
		return nil, err
	}

	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConns = config.Server.MaxIdleConns
	t.MaxConnsPerHost = config.Server.MaxConnsPerHost
	t.MaxIdleConnsPerHost = config.Server.MaxIdleConnsPerHost
	t.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialer := &net.Dialer{
			Timeout:   config.Server.DialerTimeout,
			KeepAlive: config.Server.DialerKeepAlive,
		}
		return dialer.DialContext(ctx, network, addr)
	}

	httpClient := http.Client{
		Timeout:   config.Server.HttpClientTimeout,
		Transport: t,
	}

	var providerSources []pcache.ProviderSource
	for _, backend := range backends {
		// do not send providers requests to not providers backends
		if _, ok := backend.(providersBackend); !ok {
			continue
		}
		httpSrc, err := pcache.NewHTTPSource(backend.URL().String(), &httpClient)
		if err != nil {
			return nil, fmt.Errorf("cannot create http provider source: %w", err)
		}
		providerSources = append(providerSources, httpSrc)
	}

	providerSources, err = checkProviderBackends(
		c.Context,
		providerSources,
		config.Server.PcacheStartupMaxAttempts,
		config.Server.PcacheStartupRetry,
	)
	if err != nil {
		return nil, err
	}

	pc, err := pcache.New(
		pcache.WithSource(providerSources...),
		pcache.WithRefreshInterval(config.Server.PcacheRefreshInterval),
	)
	if err != nil {
		return nil, fmt.Errorf("cannot create provider cache: %w", err)
	}

	// The finder listener is bound after the providers backends are checked,
	// so that its connections are refused while the check retries
	bound, err := lc.Listen(c.Context, "tcp", c.String(listenArg))
	if err != nil {
		return nil, err
	}
	defer func() {
		if bound != nil {
			bound.Close()
		}
	}()

	indexTemplate, err := template.ParseFS(webUI, "index.html")
	if err != nil {
		return nil, err
	}
	var indexPageBuf bytes.Buffer
	if err = indexTemplate.Execute(&indexPageBuf, struct {
		URL string
	}{
		URL: c.String(homepageURLArg),
	}); err != nil {
		return nil, err
	}
	compileTime := time.Now()

	s := server{
		ctx:                      c.Context,
		httpClient:               httpClient,
		cfgBase:                  c.String("config"),
		listener:                 bound,
		metricsListener:          mb,
		backends:                 backends,
		translateNonStreaming:    c.Bool("translateNonStreaming"),
		indexPage:                indexPageBuf.Bytes(),
		indexPageCompileTime:     compileTime,
		pcache:                   pc,
		pcounts:                  pCounts,
		detailedProvidersMetrics: c.Bool(detailedProvidersMetricsArg),
	}

	// Listeners propagated to the server, don't close on defer
	bound, mb = nil, nil

	go func() {
		tick := time.Tick(config.Server.TopProviderReportInterval)

		for {
			select {
			case <-c.Context.Done():
				return

			case <-tick:
				s.updateTopProviders()
			}
		}
	}()

	return &s, nil
}

func loadBackends(servers, cascadeServers, dhServers, providersServers, adStatusServers []string) ([]Backend, error) {
	newBackendFunc := func(s string) (Backend, error) {
		return NewBackend(s, circuitbreaker.New(
			circuitbreaker.WithFailOnContextCancel(false),
			circuitbreaker.WithHalfOpenMaxSuccesses(int64(config.Circuit.HalfOpenSuccesses)),
			circuitbreaker.WithOpenTimeout(config.Circuit.OpenTimeout),
			circuitbreaker.WithCounterResetInterval(config.Circuit.CounterReset),
			circuitbreaker.WithOnStateChangeHookFn(func(from, to circuitbreaker.State) {
				log.Infof("circuit state for %s changed from %s to %s", s, from, to)
			})), Matchers.Any)
	}

	backends := make([]Backend, 0, len(servers)+len(dhServers)+len(providersServers)+len(adStatusServers)+len(cascadeServers))
	for _, s := range servers {
		b, err := newBackendFunc(s)
		if err != nil {
			return nil, fmt.Errorf("failed to instantiate backend: %w", err)
		}
		backends = append(backends, findBackend{Backend: b})
	}
	for _, s := range dhServers {
		b, err := newBackendFunc(s)
		if err != nil {
			return nil, fmt.Errorf("failed to instantiate dh backend: %w", err)
		}
		backends = append(backends, dhBackend{Backend: b})
	}
	for _, s := range providersServers {
		b, err := newBackendFunc(s)
		if err != nil {
			return nil, fmt.Errorf("failed to instantiate provider backend: %w", err)
		}
		backends = append(backends, providersBackend{Backend: b})
	}
	for _, s := range adStatusServers {
		b, err := newBackendFunc(s)
		if err != nil {
			return nil, fmt.Errorf("failed to instantiate ad status backend: %w", err)
		}
		backends = append(backends, adStatusBackend{Backend: b})
	}

	for _, cs := range cascadeServers {
		matcher := Matchers.Any
		if config.Server.CascadeLabels != "" {
			labels := strings.Split(config.Server.CascadeLabels, ",")
			if len(labels) > 0 {
				labelMatchers := make([]HttpRequestMatcher, 0, len(labels))
				for _, label := range labels {
					labelMatchers = append(labelMatchers, Matchers.QueryParam("cascade", label))
				}
				matcher = Matchers.AnyOf(labelMatchers...)
			}
		}
		b, err := NewBackend(cs, circuitbreaker.New(
			circuitbreaker.WithFailOnContextCancel(false),
			circuitbreaker.WithHalfOpenMaxSuccesses(int64(config.CascadeCircuit.HalfOpenSuccesses)),
			circuitbreaker.WithOpenTimeout(config.CascadeCircuit.OpenTimeout),
			circuitbreaker.WithCounterResetInterval(config.CascadeCircuit.CounterReset),
			circuitbreaker.WithOnStateChangeHookFn(func(from, to circuitbreaker.State) {
				log.Infof("cascade circuit state for %s changed from %s to %s", cs, from, to)
			})), matcher)
		if err != nil {
			return nil, fmt.Errorf("failed to instantiate cascade backend: %w", err)
		}
		backends = append(backends, caskadeBackend{Backend: b})
	}

	if len(backends) == 0 {
		return nil, fmt.Errorf("no backends specified")
	}
	return backends, nil
}

func (s *server) Reload(cctx *cli.Context) error {
	surls, err := Load(s.cfgBase)
	if err != nil {
		return err
	}
	b, err := loadBackends(surls,
		cctx.StringSlice(cascadeBackendsArg),
		cctx.StringSlice(dhBackendsArg),
		cctx.StringSlice(providersBackendsArg),
		cctx.StringSlice(adStatusBackendsArg))
	if err != nil {
		return err
	}
	s.backends = b

	return nil
}

func (s *server) updateTopProviders() {
	top := s.pcounts.Top()

	// clear all labels to not report providers that are no longer in the top
	metrics.TopProvider.DeletePartialMatch(nil)

	for _, rcrd := range top {
		metrics.TopProvider.
			WithLabelValues(rcrd.Provider.String()).
			Set(float64(rcrd.Count))
	}
}

func (s *server) Serve() <-chan error {
	var cc cacheControls
	if err := cc.parse(); err != nil {
		ec := make(chan error, 1)
		ec <- err
		close(ec)
		return ec
	}
	findCache := func(next http.HandlerFunc) http.HandlerFunc {
		return withCacheControl(cc.findSuccess, cc.findNotFound, next)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/cid/", findCache(func(w http.ResponseWriter, r *http.Request) { s.findCid(w, r, false) }))
	mux.HandleFunc("/encrypted/cid/", findCache(func(w http.ResponseWriter, r *http.Request) { s.findCid(w, r, true) }))
	mux.HandleFunc("/multihash/", findCache(func(w http.ResponseWriter, r *http.Request) { s.findMultihashSubtree(w, r, false) }))
	mux.HandleFunc("/encrypted/multihash/", findCache(func(w http.ResponseWriter, r *http.Request) { s.findMultihashSubtree(w, r, true) }))
	mux.HandleFunc("/metadata/", s.findMetadataSubtree)
	mux.HandleFunc("/providers", s.providers)
	mux.HandleFunc("/providers/", s.provider)
	// The exact path is registered as well, because the mux would redirect a
	// POST on it to the path with the slash, and clients follow with a GET.
	mux.HandleFunc(adStatusPath, s.withAdStatusBackends(s.batchAdStatus))
	mux.HandleFunc(adStatusPath+"/", s.withAdStatusBackends(s.getAdStatus))
	mux.HandleFunc("/health", s.health)

	ec := make(chan error)
	delegated, err := NewDelegatedTranslator(
		s.doFind,
		s.doFindStreaming,
		cc.delegatedSuccess,
		cc.delegatedNotFound,
		config.DelegatedRouting.MaxJSONEntries,
	)
	if err != nil {
		ec <- err
		close(ec)
		return ec
	}
	// Strip prefix URI since DelegatedTranslator uses a nested mux.
	mux.Handle("/routing/v1/", http.StripPrefix("/routing/v1", delegated))

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// Do not fall back on web-ui on unknown paths. Instead, strictly check the path and
		// return 404 on anything but "/" and "index.html". Otherwise, paths that are supported by
		// some backends and not others, like "/metadata" will return text/html.
		switch r.URL.Path {
		case "/", "/index.html":
			if r.Method == http.MethodGet {
				http.ServeContent(w, r, "index.html", s.indexPageCompileTime, bytes.NewReader(s.indexPage))
				return
			}
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		default:
			http.Error(w, http.StatusText(http.StatusNotFound), http.StatusNotFound)
		}
	})

	serv := http.Server{
		Handler: http.MaxBytesHandler(mux, config.Server.MaxRequestBodySize),
	}
	go func() {
		log.Infow("finder http server listening", "listen_addr", s.listener.Addr())
		e := serv.Serve(s.listener)
		if s.ctx.Err() == nil {
			ec <- e
		}
	}()

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", metrics.WithMetrics())
	metricsMux.Handle("/debug/pprof/", metrics.WithProfile())
	metricsServ := http.Server{
		Handler: http.MaxBytesHandler(metricsMux, config.Server.MaxRequestBodySize),
	}
	go func() {
		log.Infow("metrics server listening", "listen_addr", s.metricsListener.Addr())
		e := metricsServ.Serve(s.metricsListener)
		if s.ctx.Err() == nil {
			ec <- e
		}
	}()

	go func() {
		defer close(ec)

		<-s.ctx.Done()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), config.Server.ShutdownTimeout)
		defer cancel()

		err := serv.Shutdown(shutdownCtx)
		if err != nil {
			log.Warnw("failed to shutdown", "err", err)
			ec <- err
		}

		err = metricsServ.Shutdown(shutdownCtx)
		if err != nil {
			log.Warnw("failed to shutdown metrics server", "err", err)
			ec <- err
		}
	}()

	return ec
}

func (s *server) health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "", http.StatusMethodNotAllowed)
		return
	}
	writeJsonResponse(w, http.StatusOK, []byte(`{"status":"ready"}`))
}

func writeJsonResponse(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if status != http.StatusOK {
		w.WriteHeader(status)
	}
	if _, err := w.Write(body); err != nil {
		log.Errorw("cannot write response", "err", err)
		http.Error(w, "", http.StatusInternalServerError)
	}
}

func (s *server) GetCfgBase() string {
	return s.cfgBase
}
