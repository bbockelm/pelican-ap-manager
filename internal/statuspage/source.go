package statuspage

import (
	"context"

	"github.com/PelicanPlatform/classad/classad"
	htcondor "github.com/htcondor/golang-htcondor"
)

// CollectorSource reads ads from a collector.
type CollectorSource struct {
	Collector *htcondor.Collector
}

// Ads implements AdSource.
func (c CollectorSource) Ads(ctx context.Context, constraint string, projection []string) ([]*classad.ClassAd, error) {
	if len(projection) == 0 {
		projection = []string{"*"}
	}
	ads, _, err := c.Collector.QueryAdsWithOptions(ctx, htcondor.AnyAdType, constraint, &htcondor.QueryOptions{
		Limit:      -1,
		Projection: projection,
	})
	return ads, err
}
