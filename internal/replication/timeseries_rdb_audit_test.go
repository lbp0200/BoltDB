package replication

import (
	"testing"

	"github.com/lbp0200/BoltDB/internal/store"
	"github.com/zeebo/assert"
)

func TestTimeSeriesRDBAudit_MetadataRoundTrip(t *testing.T) {
	t.Parallel()
	source := setupTestStore(t)
	defer source.Close()
	assert.NoError(t, source.TSCreate("src", store.TSCreateOptions{
		Retention: 10000, DuplicatePolicy: "LAST",
		Labels: map[string]string{"sensor": "1", "room": "kitchen"}, LabelOrder: []string{"sensor", "room"},
	}))
	assert.NoError(t, source.TSCreate("dst", store.TSCreateOptions{}))
	assert.NoError(t, source.TSAddRule("src", "dst", "avg", 100))
	_, err := source.TSAdd("src", 100, 1, store.TSAddOptions{})
	assert.NoError(t, err)
	_, err = source.TSAdd("src", 250, 3, store.TSAddOptions{})
	assert.NoError(t, err)

	data, err := GenerateRDB(source)
	assert.NoError(t, err)
	target := setupTestStore(t)
	defer target.Close()
	assert.NoError(t, LoadRDBWithStore(data, target))
	info, err := target.TSInfo("src")
	assert.NoError(t, err)
	assert.Equal(t, int64(10000), info.RetentionTime)
	assert.Equal(t, "LAST", info.DuplicatePolicy)
	assert.Equal(t, "1", info.Labels["sensor"])
	assert.Equal(t, "kitchen", info.Labels["room"])
	assert.Equal(t, []string{"sensor", "room"}, info.LabelOrder)
	assert.Equal(t, 1, len(info.Rules))
	assert.Equal(t, "dst", info.Rules[0].DestKey)
	points, err := target.TSRange("dst", "-", "+", -1)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(points))
	assert.Equal(t, 1.0, points[0].Value)
}
