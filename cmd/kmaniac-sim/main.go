package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/IBM/sarama"

	"github.com/armitageee/kmaniac/internal/config"
	"github.com/armitageee/kmaniac/internal/consume"
	"github.com/armitageee/kmaniac/internal/decode"
	"github.com/armitageee/kmaniac/internal/kafka"
)

var topicSpecs = []kafka.TopicInfo{
	{Name: "orders", Partitions: 3, ReplicationFactor: 1},
	{Name: "payments", Partitions: 2, ReplicationFactor: 1},
	{Name: "audit-events", Partitions: 1, ReplicationFactor: 1},
	{Name: "yaml-events", Partitions: 1, ReplicationFactor: 1},
	{Name: "xml-events", Partitions: 1, ReplicationFactor: 1},
	{Name: "raw-bytes", Partitions: 1, ReplicationFactor: 1},
}

var topicConfigs = map[string]map[string]string{
	"orders":       {"cleanup.policy": "delete", "retention.ms": "86400000"},
	"payments":     {"cleanup.policy": "delete", "retention.ms": "86400000"},
	"audit-events": {"cleanup.policy": "compact", "retention.ms": "86400000"},
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "kmaniac-sim:", err)
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String("config", "testdata/simulation/config.simulation.toml", "path to simulation config")
	mode := flag.String("mode", "produce", "seed, produce, verify or all")
	interval := flag.Duration("interval", time.Second, "delay between produce cycles")
	count := flag.Int("count", 0, "number of produce cycles; 0 means forever")
	contextName := flag.String("context", "", "only one context; default is all")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}
	names := cfg.Names()
	if *contextName != "" {
		if _, err := cfg.Context(*contextName); err != nil {
			return err
		}
		names = []string{*contextName}
	}

	switch *mode {
	case "seed":
		return seed(cfg, names)
	case "acls":
		return acls(cfg, names)
	case "produce":
		return produce(cfg, names, *interval, *count)
	case "verify":
		return verify(cfg, names)
	case "all":
		if err := seed(cfg, names); err != nil {
			return err
		}
		return produce(cfg, names, *interval, *count)
	default:
		return fmt.Errorf("unknown mode %q", *mode)
	}
}

func seed(cfg *config.Config, names []string) error {
	for _, name := range names {
		ctx, err := cfg.Context(name)
		if err != nil {
			return err
		}
		service, err := kafka.NewService(ctx)
		if err != nil {
			return fmt.Errorf("seed %s: %w", name, err)
		}
		for _, spec := range topicSpecs {
			err := service.CreateTopic(context.Background(), spec, topicConfigs[spec.Name])
			switch {
			case err == nil:
				fmt.Printf("[%s] created topic %s\n", name, spec.Name)
			case errors.Is(err, sarama.ErrTopicAlreadyExists):
				fmt.Printf("[%s] topic %s already exists\n", name, spec.Name)
			default:
				_ = service.Close()
				return fmt.Errorf("seed %s topic %s: %w", name, spec.Name, err)
			}
		}
		if err := service.Close(); err != nil {
			return fmt.Errorf("close %s: %w", name, err)
		}
	}
	return nil
}

func acls(cfg *config.Config, names []string) error {
	for _, name := range names {
		ctx, err := cfg.Context(name)
		if err != nil {
			return err
		}
		client, err := kafka.Dial(ctx)
		if err != nil {
			fmt.Printf("[%s] cluster unreachable, skipped: %v\n", name, err)
			continue
		}
		admin, err := sarama.NewClusterAdminFromClient(client.Sarama())
		if err != nil {
			_ = client.Close()
			fmt.Printf("[%s] cluster unreachable, skipped: %v\n", name, err)
			continue
		}
		existing, err := admin.ListAcls(sarama.AclFilter{
			ResourceType:              sarama.AclResourceAny,
			ResourcePatternTypeFilter: sarama.AclPatternAny,
			Operation:                 sarama.AclOperationAny,
			PermissionType:            sarama.AclPermissionAny,
		})
		if err != nil {
			fmt.Printf("[%s] no authorizer on the broker, skipped: %v\n", name, err)
			_ = admin.Close()
			continue
		}
		existingKeys := make(map[string]struct{}, len(existing))
		for _, resourceACL := range existing {
			for _, acl := range resourceACL.Acls {
				existingKeys[aclKey(resourceACL.Resource, *acl)] = struct{}{}
			}
		}
		for _, mock := range mockACLs {
			if _, ok := existingKeys[aclKey(mock.resource, mock.acl)]; ok {
				fmt.Printf("[%s] ACL exists: %s %s %s %s\n", name, mock.resource.ResourceName, mock.acl.Principal, mock.acl.Operation.String(), mock.acl.PermissionType.String())
				continue
			}
			if err := admin.CreateACLs([]*sarama.ResourceAcls{{Resource: mock.resource, Acls: []*sarama.Acl{&mock.acl}}}); err != nil {
				_ = admin.Close()
				return fmt.Errorf("acls %s create %s %s: %w", name, mock.resource.ResourceName, mock.acl.Principal, err)
			}
			fmt.Printf("[%s] created ACL: %s %s %s %s\n", name, mock.resource.ResourceName, mock.acl.Principal, mock.acl.Operation.String(), mock.acl.PermissionType.String())
		}
		if err := admin.Close(); err != nil {
			return fmt.Errorf("close %s: %w", name, err)
		}
	}
	return nil
}

func aclKey(resource sarama.Resource, acl sarama.Acl) string {
	return strings.Join([]string{
		resource.ResourceType.String(),
		resource.ResourceName,
		resource.ResourcePatternType.String(),
		acl.Principal,
		acl.Host,
		acl.Operation.String(),
		acl.PermissionType.String(),
	}, "|")
}

type mockACL struct {
	resource sarama.Resource
	acl      sarama.Acl
}

var mockACLs = []mockACL{
	{resource: sarama.Resource{ResourceType: sarama.AclResourceTopic, ResourceName: "orders", ResourcePatternType: sarama.AclPatternLiteral},
		acl: sarama.Acl{Principal: "User:alice", Host: "*", Operation: sarama.AclOperationWrite, PermissionType: sarama.AclPermissionAllow}},
	{resource: sarama.Resource{ResourceType: sarama.AclResourceTopic, ResourceName: "orders", ResourcePatternType: sarama.AclPatternLiteral},
		acl: sarama.Acl{Principal: "User:bob", Host: "*", Operation: sarama.AclOperationRead, PermissionType: sarama.AclPermissionAllow}},
	{resource: sarama.Resource{ResourceType: sarama.AclResourceTopic, ResourceName: "orders", ResourcePatternType: sarama.AclPatternLiteral},
		acl: sarama.Acl{Principal: "User:mallory", Host: "*", Operation: sarama.AclOperationRead, PermissionType: sarama.AclPermissionDeny}},
	{resource: sarama.Resource{ResourceType: sarama.AclResourceTopic, ResourceName: "payments", ResourcePatternType: sarama.AclPatternLiteral},
		acl: sarama.Acl{Principal: "User:alice", Host: "*", Operation: sarama.AclOperationAll, PermissionType: sarama.AclPermissionAllow}},
	{resource: sarama.Resource{ResourceType: sarama.AclResourceTopic, ResourceName: "payments", ResourcePatternType: sarama.AclPatternLiteral},
		acl: sarama.Acl{Principal: "User:bob", Host: "10.0.0.0/8", Operation: sarama.AclOperationRead, PermissionType: sarama.AclPermissionAllow}},
	{resource: sarama.Resource{ResourceType: sarama.AclResourceTopic, ResourceName: "audit-", ResourcePatternType: sarama.AclPatternPrefixed},
		acl: sarama.Acl{Principal: "User:auditor", Host: "*", Operation: sarama.AclOperationRead, PermissionType: sarama.AclPermissionAllow}},
	{resource: sarama.Resource{ResourceType: sarama.AclResourceGroup, ResourceName: "orders-consumers", ResourcePatternType: sarama.AclPatternLiteral},
		acl: sarama.Acl{Principal: "User:alice", Host: "*", Operation: sarama.AclOperationRead, PermissionType: sarama.AclPermissionAllow}},
	{resource: sarama.Resource{ResourceType: sarama.AclResourceCluster, ResourceName: "kafka-cluster", ResourcePatternType: sarama.AclPatternLiteral},
		acl: sarama.Acl{Principal: "User:alice", Host: "*", Operation: sarama.AclOperationIdempotentWrite, PermissionType: sarama.AclPermissionAllow}},
}

func produce(cfg *config.Config, names []string, interval time.Duration, count int) error {
	producers := make(map[string]sarama.SyncProducer, len(names))
	defer func() {
		for _, producer := range producers {
			_ = producer.Close()
		}
	}()
	for _, name := range names {
		ctx, err := cfg.Context(name)
		if err != nil {
			return err
		}
		saramaConfig, err := kafka.NewSaramaConfig(ctx)
		if err != nil {
			return err
		}
		saramaConfig.Producer.Return.Successes = true
		producer, err := sarama.NewSyncProducer(ctx.Brokers, saramaConfig)
		if err != nil {
			return fmt.Errorf("create producer for %s: %w", name, err)
		}
		producers[name] = producer
	}

	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	for cycle := 0; count == 0 || cycle < count; cycle++ {
		for _, name := range names {
			for _, spec := range topicSpecs {
				key, value := sampleRecord(name, spec.Name, cycle, time.Now().UTC())
				_, _, err := producers[name].SendMessage(&sarama.ProducerMessage{
					Topic: spec.Name,
					Key:   sarama.ByteEncoder(key),
					Value: sarama.ByteEncoder(value),
				})
				if err != nil {
					return fmt.Errorf("produce %s/%s: %w", name, spec.Name, err)
				}
			}
		}
		fmt.Printf("cycle %d: sent %d messages across %d contexts\n", cycle+1, len(names)*len(topicSpecs), len(names))
		if count > 0 && cycle+1 >= count {
			break
		}
		select {
		case <-signalCtx.Done():
			return nil
		case <-time.After(interval):
		}
	}
	return nil
}

func verify(cfg *config.Config, names []string) error {
	for _, name := range names {
		ctx, err := cfg.Context(name)
		if err != nil {
			return err
		}
		service, err := kafka.NewService(ctx)
		if err != nil {
			return err
		}
		for _, spec := range topicSpecs {
			stream, err := service.StartStream(consume.Spec{Topic: spec.Name, Kind: consume.StartEarliest})
			if err != nil {
				_ = service.Close()
				return err
			}
			select {
			case record, ok := <-stream.Messages:
				if !ok {
					_ = service.Close()
					return fmt.Errorf("verify %s/%s: stream closed", name, spec.Name)
				}
				fmt.Printf("[%s] %s: partition=%d offset=%d key=%s value=%s\n", name, spec.Name, record.Partition, record.Offset, decode.Preview(string(record.Key), 40), decode.Preview(string(record.Value), 100))
			case err := <-stream.Errors:
				_ = service.Close()
				return err
			case <-time.After(10 * time.Second):
				_ = service.Close()
				return fmt.Errorf("verify %s/%s: timed out waiting for a message", name, spec.Name)
			}
			stream.Close()
		}
		if err := service.Close(); err != nil {
			return err
		}
	}
	return nil
}

func sampleRecord(cluster, topic string, cycle int, now time.Time) ([]byte, []byte) {
	timestamp := now.Format(time.RFC3339Nano)
	switch topic {
	case "orders":
		return []byte(fmt.Sprintf("order-%04d", cycle)), []byte(fmt.Sprintf(`{"id":"order-%04d","cluster":%q,"customer":"customer-%d","amount":%.2f,"created_at":%q}`, cycle, cluster, cycle%5, 10.5+float64(cycle), timestamp))
	case "payments":
		return []byte(fmt.Sprintf("payment-%04d", cycle)), []byte(fmt.Sprintf(`{"id":"payment-%04d","order_id":"order-%04d","cluster":%q,"status":"authorized","amount":%.2f}`, cycle, cycle, cluster, 10.5+float64(cycle)))
	case "audit-events":
		return []byte(fmt.Sprintf("audit-%04d", cycle)), []byte(fmt.Sprintf("cluster=%s event=login actor=user-%d at=%s", cluster, cycle%3, timestamp))
	case "yaml-events":
		return []byte(fmt.Sprintf("yaml-%04d", cycle)), []byte(fmt.Sprintf("cluster: %s\nid: yaml-%04d\nstatus: ok\nitems:\n  - one\n  - two\n", cluster, cycle))
	case "xml-events":
		return []byte(fmt.Sprintf("xml-%04d", cycle)), []byte(fmt.Sprintf("<event><cluster>%s</cluster><id>xml-%04d</id><status>ok</status></event>", cluster, cycle))
	case "raw-bytes":
		return []byte(fmt.Sprintf("raw-%04d", cycle)), []byte{0x00, 0x01, byte(cycle), 0xff, 0x10, 0x20, 0x7f}
	default:
		return []byte(fmt.Sprintf("%s-%04d", topic, cycle)), []byte(fmt.Sprintf(`{"topic":%q,"cycle":%d}`, topic, cycle))
	}
}
