
package crawler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/chaitanyachute/Concurrent-web-crawler/internal/ratelimiter"
)

const defaultMaxBodyBytes int64 = 2 << 20 

type Config struct {
	Workers       int
	MaxPages      int
	MaxBodyBytes  int64
	Client        *http.Client
	Limiter       *ratelimit.Limiter
	SameHostOnly  bool
}

type Crawler struct {
	client       *http.Client
	limiter      *ratelimit.Limiter
	workers      int
	maxPages     int
	maxBodyBytes int64
	sameHostOnly bool
}

type Result struct {
	URL   string
	Links []string
	Err   error
}

func NewCrawler(cfg Config) (*Crawler, error) {
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}

	if cfg.MaxPages <= 0 {
		cfg.MaxPages = 1000
	}

	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaultMaxBodyBytes
	}

	if cfg.Limiter == nil {
		return nil, fmt.Errorf("rate limiter is required")
	}

	if cfg.Client == nil {
		cfg.Client = &http.Client{
			Timeout: 15 * time.Second,
		}
	}

	return &Crawler{
		client:       cfg.Client,
		limiter:      cfg.Limiter,
		workers:      cfg.Workers,
		maxPages:     cfg.MaxPages,
		maxBodyBytes: cfg.MaxBodyBytes,
		sameHostOnly: cfg.SameHostOnly,
	}, nil
}

func (c *Crawler) fetchPage(
	ctx context.Context,
	rawURL string,
) Result {

	result := Result{
		URL: rawURL,
	}

	if err := c.limiter.Wait(ctx); err != nil {
		result.Err = err
		return result
	}

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodGet,
		rawURL,
		nil,
	)
	if err != nil {
		result.Err = err
		return result
	}

	resp, err := c.client.Do(req)
	if err != nil {
		result.Err = err
		return result
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		result.Err = fmt.Errorf(
			"HTTP request failed: %s",
			resp.Status,
		)
		return result
	}

	body, err := io.ReadAll(
		io.LimitReader(resp.Body, c.maxBodyBytes+1),
	)
	if err != nil {
		result.Err = err
		return result
	}

	if int64(len(body)) > c.maxBodyBytes {
		result.Err = fmt.Errorf("response body exceeds size limit")
		return result
	}

	base, err := url.Parse(rawURL)
	if err != nil {
		result.Err = err
		return result
	}

	result.Links = ExtractLinks(base, string(body))

	return result
}

func (c *Crawler) worker(
	ctx context.Context,
	jobs <-chan string,
	results chan<- Result,
	wg *sync.WaitGroup,
) {
	defer wg.Done()

	for {
		select {
		case <-ctx.Done():
			return

		case rawURL, ok := <-jobs:
			if !ok {
				return
			}

			result := c.fetchPage(ctx, rawURL)

			select {
			case results <- result:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (c *Crawler) Crawl(
	ctx context.Context,
	startURL string,
) ([]Result, error) {

	parsed, err := url.Parse(startURL)
	if err != nil {
		return nil, err
	}

	start, ok := Normalize(parsed)
	if !ok {
		return nil, fmt.Errorf("invalid starting URL: %s", startURL)
	}

	startURL = start.String()

	jobs := make(chan string)
	results := make(chan Result, c.workers)

	
	var wg sync.WaitGroup

	for i := 0; i < c.workers; i++ {
		wg.Add(1)

		go c.worker(
			ctx,
			jobs,
			results,
			&wg,
		)
	}

	defer func() {
		close(jobs)
		wg.Wait()
	}()

	visited := make(map[string]bool)
	queue := []string{startURL}

	inFlight := 0

	scheduled := 1

	var crawled []Result

	startHost := start.Host

	for len(queue) > 0 || inFlight > 0 {

		if err := ctx.Err(); err != nil {
			return crawled, err
		}

		var jobCh chan string
		var nextURL string

		if len(queue) > 0 && inFlight < c.workers {
			jobCh = jobs
			nextURL = queue[0]
		}

		select {

		case jobCh <- nextURL:

			queue = queue[1:]
			visited[nextURL] = true
			inFlight++

		case result := <-results:

			inFlight--

			crawled = append(crawled, result)

			if result.Err != nil {
				continue
			}

			for _, link := range result.Links {

				if scheduled >= c.maxPages {
					break
				}

				u, err := url.Parse(link)
				if err != nil {
					continue
				}

				normalized, ok := Normalize(u)
				if !ok {
					continue
				}

				link = normalized.String()

				if c.sameHostOnly && normalized.Host != startHost {
					continue
				}

				if visited[link] {
					continue
				}

				visited[link] = true

				queue = append(queue, link)
				scheduled++
			}

		case <-ctx.Done():
			return crawled, ctx.Err()
		}
	}

	return crawled, nil
}
