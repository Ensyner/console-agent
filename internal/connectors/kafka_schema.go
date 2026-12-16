package connectors

import (
	"context"
	"sort"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

// Tetos do schema do Kafka (plano 14).
const (
	MaxKafkaTopics     = 1000
	MaxKafkaPartitions = 4000
	MaxKafkaGroups     = 500
)

// kafkaTopicConfigs são as configs mostradas na árvore. O resto fica de fora.
var kafkaTopicConfigs = []string{
	"cleanup.policy", "retention.ms", "retention.bytes", "segment.bytes",
	"min.insync.replicas", "max.message.bytes", "compression.type",
}

type KafkaConfig struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type KafkaPartition struct {
	Partition   int32   `json:"partition"`
	Leader      int32   `json:"leader"`
	Replicas    []int32 `json:"replicas"`
	ISR         []int32 `json:"isr"`
	StartOffset int64   `json:"startOffset"`
	EndOffset   int64   `json:"endOffset"`
}

// KafkaTopicGroup é o lag de um grupo neste tópico.
type KafkaTopicGroup struct {
	Name string `json:"name"`
	Lag  int64  `json:"lag"`
}

type KafkaTopic struct {
	Name              string            `json:"name"`
	ReplicationFactor int               `json:"replicationFactor"`
	Messages          int64             `json:"messages"`
	Configs           []KafkaConfig     `json:"configs"`
	Partitions        []KafkaPartition  `json:"partitions"`
	Groups            []KafkaTopicGroup `json:"groups"`
	Error             string            `json:"error,omitempty"`
}

type KafkaGroupPartition struct {
	Partition int32  `json:"partition"`
	Committed int64  `json:"committed"`
	End       int64  `json:"end"`
	Lag       int64  `json:"lag"`
	Member    string `json:"member,omitempty"`
}

type KafkaGroupTopic struct {
	Topic      string                `json:"topic"`
	Lag        int64                 `json:"lag"`
	Partitions []KafkaGroupPartition `json:"partitions"`
}

type KafkaGroup struct {
	Name     string            `json:"name"`
	State    string            `json:"state"`
	Protocol string            `json:"protocol"`
	Members  int               `json:"members"`
	Lag      int64             `json:"lag"`
	Topics   []KafkaGroupTopic `json:"topics"`
	Error    string            `json:"error,omitempty"`
}

type KafkaSchemaResult struct {
	Topics     []KafkaTopic `json:"topics"`
	Groups     []KafkaGroup `json:"groups"`
	Truncated  bool         `json:"truncated"`
	DurationMs int64        `json:"durationMs"`
}

// SchemaKafka lista tópicos (partições, réplicas, ISR, configs principais,
// offsets de início e fim) e grupos de consumo com lag por partição. Só lê
// metadata e offsets: não entra em grupo nem faz commit.
func SchemaKafka(ctx context.Context, t Target) (KafkaSchemaResult, error) {
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, CommandTimeout)
	defer cancel()
	client, err := connectKafka(t)
	if err != nil {
		return KafkaSchemaResult{}, err
	}
	defer client.Close()
	admin := kadm.NewClient(client)

	out := KafkaSchemaResult{Topics: []KafkaTopic{}, Groups: []KafkaGroup{}}
	details, err := admin.ListTopics(ctx)
	if err != nil {
		return KafkaSchemaResult{}, err
	}
	names := details.Names()
	sort.Strings(names)
	if len(names) > MaxKafkaTopics {
		names = names[:MaxKafkaTopics]
		out.Truncated = true
	}
	var starts, ends kadm.ListedOffsets
	configs := map[string][]KafkaConfig{}
	if len(names) > 0 {
		if starts, err = admin.ListStartOffsets(ctx, names...); err != nil {
			return KafkaSchemaResult{}, err
		}
		if ends, err = admin.ListEndOffsets(ctx, names...); err != nil {
			return KafkaSchemaResult{}, err
		}
		// Configs são opcionais: sem permissão de DescribeConfigs, a árvore
		// sai sem elas.
		if described, err := admin.DescribeTopicConfigs(ctx, names...); err == nil {
			for _, resource := range described {
				configs[resource.Name] = pickKafkaConfigs(resource.Configs)
			}
		}
	}
	budget := MaxKafkaPartitions
	index := map[string]int{}
	for _, name := range names {
		detail := details[name]
		topic := KafkaTopic{Name: name, Configs: configs[name], Partitions: []KafkaPartition{}, Groups: []KafkaTopicGroup{}}
		if topic.Configs == nil {
			topic.Configs = []KafkaConfig{}
		}
		if detail.Err != nil {
			topic.Error = detail.Err.Error()
		}
		for _, id := range sortedPartitions(detail.Partitions) {
			partition := detail.Partitions[id]
			if len(partition.Replicas) > topic.ReplicationFactor {
				topic.ReplicationFactor = len(partition.Replicas)
			}
			start, _ := starts.Lookup(name, id)
			end, _ := ends.Lookup(name, id)
			if end.Offset > start.Offset && start.Offset >= 0 {
				topic.Messages += end.Offset - start.Offset
			}
			if budget <= 0 {
				out.Truncated = true
				continue
			}
			budget--
			topic.Partitions = append(topic.Partitions, KafkaPartition{
				Partition:   id,
				Leader:      partition.Leader,
				Replicas:    nonNil(partition.Replicas),
				ISR:         nonNil(partition.ISR),
				StartOffset: start.Offset,
				EndOffset:   end.Offset,
			})
		}
		index[name] = len(out.Topics)
		out.Topics = append(out.Topics, topic)
	}

	groups, err := kafkaGroups(ctx, admin)
	if err != nil {
		return KafkaSchemaResult{}, err
	}
	if len(groups) > MaxKafkaGroups {
		groups = groups[:MaxKafkaGroups]
		out.Truncated = true
	}
	for _, group := range groups {
		for _, topic := range group.Topics {
			if i, ok := index[topic.Topic]; ok {
				out.Topics[i].Groups = append(out.Topics[i].Groups, KafkaTopicGroup{Name: group.Name, Lag: topic.Lag})
			}
		}
	}
	out.Groups = groups
	out.DurationMs = time.Since(started).Milliseconds()
	return out, nil
}

// kafkaGroups lê os grupos e o lag de cada um por tópico e partição.
func kafkaGroups(ctx context.Context, admin *kadm.Client) ([]KafkaGroup, error) {
	lags, err := admin.Lag(ctx)
	if err != nil {
		return nil, err
	}
	groups := []KafkaGroup{}
	lags.Each(func(described kadm.DescribedGroupLag) {
		group := KafkaGroup{
			Name:     described.Group,
			State:    described.State,
			Protocol: described.Protocol,
			Members:  len(described.Members),
			Topics:   []KafkaGroupTopic{},
		}
		if err := described.Error(); err != nil {
			group.Error = err.Error()
		}
		topics := make([]string, 0, len(described.Lag))
		for topic := range described.Lag {
			topics = append(topics, topic)
		}
		sort.Strings(topics)
		for _, name := range topics {
			partitions := described.Lag[name]
			topic := KafkaGroupTopic{Topic: name, Partitions: []KafkaGroupPartition{}}
			for _, id := range sortedPartitions(partitions) {
				lag := partitions[id]
				row := KafkaGroupPartition{Partition: id, Committed: lag.Commit.At, End: lag.End.Offset, Lag: lag.Lag}
				if lag.Member != nil {
					row.Member = lag.Member.ClientID
				}
				if lag.Lag > 0 {
					topic.Lag += lag.Lag
				}
				topic.Partitions = append(topic.Partitions, row)
			}
			group.Lag += topic.Lag
			group.Topics = append(group.Topics, topic)
		}
		groups = append(groups, group)
	})
	sort.Slice(groups, func(i, j int) bool { return groups[i].Name < groups[j].Name })
	return groups, nil
}

func pickKafkaConfigs(all []kadm.Config) []KafkaConfig {
	values := map[string]string{}
	for _, config := range all {
		if !config.Sensitive && config.Value != nil {
			values[config.Key] = *config.Value
		}
	}
	out := []KafkaConfig{}
	for _, key := range kafkaTopicConfigs {
		if value, ok := values[key]; ok {
			out = append(out, KafkaConfig{Name: key, Value: value})
		}
	}
	return out
}

func nonNil(values []int32) []int32 {
	if values == nil {
		return []int32{}
	}
	return values
}
