package crawler

import (
	"net/url"
	"regexp"
	"strings"
)

var linkRegex = regexp.MustCompile(
	`(?is)<a\b[^>]*?\bhref\s*=\s*(?:"([^"]*)"|'([^']*)')`,
)

// Normalize cleans a URL and rejects unsupported schemes.
func Normalize(u *url.URL) (*url.URL, bool) {
	if u == nil {
		return nil, false
	}

	// Work on a copy instead of modifying the original URL.
	normalized := *u

	// Only HTTP and HTTPS URLs are supported.
	normalized.Scheme = strings.ToLower(normalized.Scheme)

	if normalized.Scheme != "http" &&
		normalized.Scheme != "https" {
		return nil, false
	}

	// A valid HTTP URL must have a hostname.
	if normalized.Hostname() == "" {
		return nil, false
	}

	// Normalize hostname and host casing.
	normalized.Host = strings.ToLower(normalized.Host)

	// Remove URL fragments.
	normalized.Fragment = ""
	normalized.RawFragment = ""

	// Ensure the URL has a path.
	if normalized.Path == "" {
		normalized.Path = "/"
	}

	return &normalized, true
}

func ExtractLinks(base *url.URL, body string) []string {
	matches := linkRegex.FindAllStringSubmatch(body, -1)

	var links []string
	seen := make(map[string]bool)

	for _, match := range matches {
		href := match[1]

		if href == "" {
			href = match[2]
		}

		href = strings.TrimSpace(href)

		if href == "" {
			continue
		}

		// Parse the extracted href.
		ref, err := url.Parse(href)
		if err != nil {
			continue
		}

		// Convert relative URLs into absolute URLs.
		resolved := base.ResolveReference(ref)

		// Normalize and validate the URL.
		normalized, ok := Normalize(resolved)
		if !ok {
			continue
		}

		link := normalized.String()

		// Avoid duplicate URLs.
		if !seen[link] {
			seen[link] = true
			links = append(links, link)
		}
	}

	return links
}
