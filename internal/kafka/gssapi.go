package kafka

import (
	"fmt"
	"os"
	"strings"

	"github.com/IBM/sarama"
	krb5config "github.com/jcmturner/gokrb5/v8/config"
	"github.com/jcmturner/gokrb5/v8/credentials"

	"github.com/armitageee/kmaniac/internal/config"
)

func BuildGSSAPIConfig(auth config.Auth) (sarama.GSSAPIConfig, error) {
	krb5Conf := firstNonEmpty(auth.Krb5Conf, os.Getenv("KRB5_CONFIG"), "/etc/krb5.conf")
	out := sarama.GSSAPIConfig{
		ServiceName:        firstNonEmpty(auth.ServiceName, "kafka"),
		KerberosConfigPath: krb5Conf,
		DisablePAFXFAST:    auth.DisablePAFXFAST,
	}
	username, realm := splitPrincipal(auth.Principal)
	username = firstNonEmpty(auth.Username, username)
	realm = firstNonEmpty(auth.Realm, realm)

	switch {
	case auth.Keytab != "":
		out.AuthType = sarama.KRB5_KEYTAB_AUTH
		out.KeyTabPath = auth.Keytab
	case auth.PasswordEnv != "" || auth.PasswordFile != "":
		password, err := auth.Password()
		if err != nil {
			return out, err
		}
		out.AuthType = sarama.KRB5_USER_AUTH
		out.Password = password
	default:
		out.AuthType = sarama.KRB5_CCACHE_AUTH
		path, err := ccachePath(auth.CCache)
		if err != nil {
			return out, err
		}
		out.CCachePath = path
		if cc, err := credentials.LoadCCache(path); err == nil {
			if username == "" {
				username = cc.GetClientPrincipalName().PrincipalNameString()
			}
			if realm == "" {
				realm = cc.GetClientRealm()
			}
		}
	}

	if realm == "" {
		if krb5, err := krb5config.Load(krb5Conf); err == nil {
			realm = krb5.LibDefaults.DefaultRealm
		}
	}
	if username == "" {
		return out, fmt.Errorf("kerberos requires principal or username")
	}
	if realm == "" {
		return out, fmt.Errorf("kerberos realm is unknown: set auth.realm, auth.principal or default_realm in %s", krb5Conf)
	}
	out.Username = username
	out.Realm = realm
	return out, nil
}

func splitPrincipal(principal string) (string, string) {
	principal = strings.TrimSpace(principal)
	if index := strings.LastIndex(principal, "@"); index > 0 {
		return principal[:index], principal[index+1:]
	}
	return principal, ""
}

func ccachePath(explicit string) (string, error) {
	path := firstNonEmpty(explicit, os.Getenv("KRB5CCNAME"))
	if path == "" {
		return fmt.Sprintf("/tmp/krb5cc_%d", os.Getuid()), nil
	}
	if strings.HasPrefix(path, "FILE:") {
		return strings.TrimPrefix(path, "FILE:"), nil
	}
	if index := strings.Index(path, ":"); index > 0 && !strings.Contains(path[:index], "/") {
		return "", fmt.Errorf("unsupported credentials cache %q: gokrb5 reads FILE: caches only; export it with KRB5CCNAME=FILE:/path", path)
	}
	return path, nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
