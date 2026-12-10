package server

import (
	"fmt"
	"testing"
	"time"

	"heckel.io/ntfy/v2/model"
)

func BenchmarkTopicStatsRegistrySnapshot100k(b *testing.B) {
	const topicCount = 100000
	registry := newTopicStatsRegistry()
	now := time.Now()
	for i := 0; i < topicCount; i++ {
		registry.RecordPublish(model.NewDefaultMessage(fmt.Sprintf("topic%06d", i), "hello"), now)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if len(registry.Snapshot(now)) != topicCount {
			b.Fatal("unexpected snapshot size")
		}
	}
}
