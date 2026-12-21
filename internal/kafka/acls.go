package kafka

import (
	"context"
	"fmt"
	"sort"

	"github.com/IBM/sarama"
)

type ACL struct {
	ResourceType string
	ResourceName string
	PatternType  string
	Principal    string
	Host         string
	Operation    string
	Permission   string
}

// ListACLs returns every ACL visible to the session credentials (DescribeAcls
// with a match-all filter). Brokers without an authorizer answer with an
// error; it is returned wrapped so the UI can show the broker's message.
func (s *Service) ListACLs(ctx context.Context) ([]ACL, error) {
	filter := sarama.AclFilter{
		ResourceType:              sarama.AclResourceAny,
		ResourcePatternTypeFilter: sarama.AclPatternAny,
		Operation:                 sarama.AclOperationAny,
		PermissionType:            sarama.AclPermissionAny,
	}
	resourceAcls, err := s.admin.ListAcls(filter)
	if err != nil {
		return nil, fmt.Errorf("list ACLs: %w", err)
	}
	acls := make([]ACL, 0, len(resourceAcls))
	for _, resourceACL := range resourceAcls {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, acl := range resourceACL.Acls {
			acls = append(acls, ACL{
				ResourceType: resourceACL.ResourceType.String(),
				ResourceName: resourceACL.ResourceName,
				PatternType:  resourceACL.ResourcePatternType.String(),
				Principal:    acl.Principal,
				Host:         acl.Host,
				Operation:    acl.Operation.String(),
				Permission:   acl.PermissionType.String(),
			})
		}
	}
	sort.Slice(acls, func(i, j int) bool {
		if acls[i].ResourceType != acls[j].ResourceType {
			return acls[i].ResourceType < acls[j].ResourceType
		}
		if acls[i].ResourceName != acls[j].ResourceName {
			return acls[i].ResourceName < acls[j].ResourceName
		}
		if acls[i].Principal != acls[j].Principal {
			return acls[i].Principal < acls[j].Principal
		}
		return acls[i].Operation < acls[j].Operation
	})
	return acls, nil
}
