package kafka

import (
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

type RecordHeaderCarrier struct {
	Headers *[]kgo.RecordHeader
}

func (c RecordHeaderCarrier) Get(key string) string {
	if c.Headers == nil {
		return ""
	}
	for _, h := range *c.Headers {
		if strings.EqualFold(h.Key, key) {
			return string(h.Value)
		}
	}
	return ""
}

func (c RecordHeaderCarrier) Set(key, val string) {
	if c.Headers == nil {
		return
	}
	for i, h := range *c.Headers {
		if strings.EqualFold(h.Key, key) {
			(*c.Headers)[i].Value = []byte(val)
			return
		}
	}
	*c.Headers = append(*c.Headers, kgo.RecordHeader{
		Key:   key,
		Value: []byte(val),
	})
}

func (c RecordHeaderCarrier) Keys() []string {
	if c.Headers == nil {
		return nil
	}
	keys := make([]string, 0, len(*c.Headers))
	for _, h := range *c.Headers {
		keys = append(keys, h.Key)
	}
	return keys
}
