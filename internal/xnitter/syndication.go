package xnitter

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/yilong-musk/feedmesh/internal/upstream"
)

const (
	// SyndicationURL is the public FxTwitter status API.
	SyndicationURL    = "https://api.fxtwitter.com"
	enrichConcurrency = 4
	enrichTimeout     = 6 * time.Second
	enrichBudget      = 15 * time.Second
)

type syndicationDoc struct {
	IDStr             string `json:"id"`
	Text              string `json:"text"`
	FavoriteCount     int    `json:"likes"`
	ConversationCount int    `json:"replies"`
	Views             int64  `json:"views"`
	User              struct {
		IDStr      string `json:"id"`
		ScreenName string `json:"screen_name"`
		Name       string `json:"name"`
	} `json:"author"`
	Media struct {
		Videos []syndicationVideo `json:"videos"`
		Photos []struct {
			URL string `json:"url"`
		} `json:"photos"`
	} `json:"media"`
	Quoted *syndicationDoc `json:"quote"`
}
type syndicationVideo struct {
	Duration float64              `json:"duration"`
	Poster   string               `json:"thumbnail_url"`
	URL      string               `json:"url"`
	Variants []syndicationVariant `json:"formats"`
}
type syndicationVariant struct {
	Type string `json:"container"`
	Src  string `json:"url"`
}

var variantSizeRe = regexp.MustCompile(`/(\d+)x(\d+)/`)

// enrich fills playable media and engagement counts for the items that need
// them. Failures are per item and never change the post itself.
func (c *Client) enrich(ctx context.Context, handle string, tweets []Tweet) {
	if c.disableEnrich || c.syndicationURL == "" || len(tweets) == 0 {
		return
	}
	budgetCtx, cancel := context.WithTimeout(ctx, enrichBudget)
	defer cancel()

	order := make([]int, 0, len(tweets))
	for _, video := range []bool{true, false} {
		for i := range tweets {
			if (tweets[i].Video != nil) == video {
				order = append(order, i)
			}
		}
	}
	var wg sync.WaitGroup
	errs := make([]error, len(order))
	started := 0
schedule:
	for _, i := range order {
		select {
		case c.enrichSlots <- struct{}{}:
		case <-budgetCtx.Done():
			break schedule
		}
		c.mu.Lock()
		cooling := c.now().Before(c.enrichUntil)
		c.mu.Unlock()
		if cooling || budgetCtx.Err() != nil {
			<-c.enrichSlots
			break
		}
		started++
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-c.enrichSlots }()
			doc, err := c.fetchSyndication(budgetCtx, tweets[i].ID)
			if err != nil {
				errs[i] = err
				return
			}
			applySyndication(&tweets[i], doc)
		}()
	}
	wg.Wait()
	if started == 0 {
		return
	}
	failed := 0
	reason := "page budget exhausted"
	for _, err := range errs {
		if err != nil {
			if failed == 0 {
				reason = err.Error()
			}
			failed++
		}
	}
	if failed > 0 || started < len(order) {
		msg := "x enrichment incomplete"
		if failed == started {
			msg = "x enrichment failed for every item"
		}
		c.log.Warn(msg, "handle", handle, "items", len(tweets), "failed", failed, "skipped", len(order)-started, "error", reason)
	}
}

func (c *Client) fetchSyndication(ctx context.Context, id string) (*syndicationDoc, error) {
	if !numericIDRe.MatchString(id) {
		return nil, fmt.Errorf("invalid post ID")
	}
	target := strings.TrimRight(c.syndicationURL, "/") + "/status/" + id
	reqCtx, cancel := context.WithTimeout(ctx, enrichTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "feedmesh/1.0 (+https://github.com/flammu/feedmesh)")
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusForbidden {
		now := c.now()
		until := now.Add(10 * time.Minute)
		retry := resp.Header.Get("Retry-After")
		if seconds, err := strconv.ParseUint(retry, 10, 32); err == nil {
			until = maxTime(until, now.Add(time.Duration(seconds)*time.Second))
		} else if at, err := http.ParseTime(retry); err == nil {
			until = maxTime(until, at)
		}
		c.mu.Lock()
		c.enrichUntil = maxTime(c.enrichUntil, until)
		c.mu.Unlock()
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("FxTwitter HTTP %d", resp.StatusCode)
	}
	body, err := upstream.ReadBody(resp.Body, 1<<20)
	if err != nil {
		return nil, err
	}
	var result struct {
		Code  int            `json:"code"`
		Tweet syndicationDoc `json:"tweet"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return nil, fmt.Errorf("FxTwitter parse: %w", err)
	}
	if result.Code != 200 || result.Tweet.IDStr != id {
		return nil, fmt.Errorf("FxTwitter missing or mismatched post (code %d)", result.Code)
	}
	return &result.Tweet, nil
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func mediaURL(raw, host string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Host != host {
		return ""
	}
	return raw
}

func (d *syndicationDoc) mergeVideo(dest **Video) {
	if len(d.Media.Videos) == 0 {
		return
	}
	v := d.Media.Videos[0]
	if *dest == nil {
		*dest = &Video{}
	}
	if src := bestMP4(append(v.Variants, syndicationVariant{Type: "mp4", Src: v.URL})); src != "" {
		(*dest).URL = src
	}
	if poster := mediaURL(v.Poster, "pbs.twimg.com"); poster != "" {
		(*dest).Thumbnail = poster
	}
	(*dest).DurationMS = int(math.Round(v.Duration * 1000))
	(*dest).Views = d.Views
}

// applySyndication merges the embed document into an RSS-derived tweet. Values
// already read from the RSS are kept unless the embed has a better one.
func applySyndication(t *Tweet, doc *syndicationDoc) {
	if doc.User.IDStr != "" {
		t.AuthorID = doc.User.IDStr
	}
	t.Likes = doc.FavoriteCount
	t.Replies = doc.ConversationCount
	doc.mergeVideo(&t.Video)
	if q := doc.Quoted; q != nil && numericIDRe.MatchString(q.IDStr) && (t.Quoted == nil || t.Quoted.ID == "" || t.Quoted.ID == q.IDStr) {
		if t.Quoted == nil {
			t.Quoted = &Quoted{}
		}
		qt := t.Quoted
		if qt.ID == "" {
			qt.ID = q.IDStr
		}
		if qt.Author == "" {
			qt.Author = q.User.ScreenName
		}
		if qt.AuthorName == "" {
			qt.AuthorName = q.User.Name
		}
		if qt.Text == "" {
			qt.Text = nonLinkText(q.Text)
		}
		if qt.URL == "" && qt.ID != "" {
			if qt.Author != "" {
				qt.URL = "https://x.com/" + qt.Author + "/status/" + qt.ID
			} else {
				qt.URL = "https://x.com/i/status/" + qt.ID
			}
		}
		for _, p := range q.Media.Photos {
			if u := upgradeMediaURL(mediaURL(p.URL, "pbs.twimg.com")); u != "" {
				qt.Images = appendUnique(qt.Images, u)
			}
		}
		q.mergeVideo(&qt.Video)
	}
}

// nonLinkText keeps embed text only when it says something: a media-only post
// carries nothing but the t.co link to its own media.
func nonLinkText(text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return ""
	}
	for _, field := range strings.Fields(text) {
		if !strings.HasPrefix(field, "http://") && !strings.HasPrefix(field, "https://") {
			return text
		}
	}
	return ""
}

// bestMP4 picks the highest-resolution MP4 variant; HLS playlists are ignored
// because most readers cannot play them from an RSS enclosure.
func bestMP4(variants []syndicationVariant) string {
	best := ""
	bestArea := -1
	for _, v := range variants {
		if !strings.EqualFold(v.Type, "mp4") || mediaURL(v.Src, "video.twimg.com") == "" || !strings.HasSuffix(strings.SplitN(v.Src, "?", 2)[0], ".mp4") {
			continue
		}
		area := 0
		if m := variantSizeRe.FindStringSubmatch(v.Src); m != nil {
			w, _ := strconv.Atoi(m[1])
			h, _ := strconv.Atoi(m[2])
			area = w * h
		}
		if area >= bestArea {
			best, bestArea = v.Src, area
		}
	}
	return best
}

func appendUnique(list []string, item string) []string {
	for _, existing := range list {
		if existing == item {
			return list
		}
	}
	return append(list, item)
}
