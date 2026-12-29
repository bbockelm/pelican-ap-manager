package webserver

import (
	"fmt"
	"strings"

	htcondor "github.com/htcondor/golang-htcondor"
	condorconfig "github.com/htcondor/golang-htcondor/config"

	pelicanconfig "github.com/bbockelm/pelican-ap-manager/internal/config"
)

// Configuration macros for the web server. They keep the PELICAN_MANAGER_
// prefix they have always had, so an existing configuration works unchanged
// whether the server runs inside pelican-man or as the standalone pelican-web
// daemon.
const (
	macroListenAddress = "PELICAN_MANAGER_WEB_LISTEN_ADDRESS"
	macroSocketPath    = "PELICAN_REGISTRATION_SOCKET"
	macroTLSCert       = "PELICAN_MANAGER_WEB_TLS_CERT"
	macroTLSKey        = "PELICAN_MANAGER_WEB_TLS_KEY"
	macroDBPath        = "PELICAN_MANAGER_WEB_DB_PATH"
)

// LoadConfig derives the web server's settings from the HTCondor
// configuration. The caller supplies the Logger.
//
// The macros keep the PELICAN_MANAGER_ prefix they have always had even though
// the server is now its own daemon, so an existing configuration keeps working
// across the split.
func LoadConfig(condorCfg *condorconfig.Config) (*ServerConfig, error) {
	if condorCfg == nil {
		return nil, fmt.Errorf("webserver: nil HTCondor configuration")
	}

	spoolDir := macroValue(condorCfg, "SPOOL")
	if spoolDir == "" {
		spoolDir = "./data"
	}

	cfg := &ServerConfig{
		SocketPath:     fmt.Sprintf("%s/pelican_manager.sock", spoolDir),
		TLSCert:        fmt.Sprintf("%s/pelican-certs/server.crt", spoolDir),
		TLSKey:         fmt.Sprintf("%s/pelican-certs/server.key", spoolDir),
		DBPath:         fmt.Sprintf("%s/pelican-web.db", spoolDir),
		HTCondorConfig: condorCfg,
	}

	// Where pelican-man's ads are, for the status page: the same collector
	// and schedd name pelican-man itself uses.
	cfg.CollectorHost, _ = pelicanconfig.CollectorAndSchedd(condorCfg)
	cfg.ScheddName = pelicanconfig.AdvertisedSchedd(condorCfg)

	if v := macroValue(condorCfg, macroListenAddress); v != "" {
		cfg.ListenAddress = v
	}
	if v := macroValue(condorCfg, macroSocketPath); v != "" {
		cfg.SocketPath = v
	}
	if v := macroValue(condorCfg, macroTLSCert); v != "" {
		cfg.TLSCert = v
	}
	if v := macroValue(condorCfg, macroTLSKey); v != "" {
		cfg.TLSKey = v
	}
	if v := macroValue(condorCfg, macroDBPath); v != "" {
		cfg.DBPath = v
	}

	// The schedd address feeds the golang-htcondor HTTP API handler mounted at
	// /api/. Configured explicitly, or read from the schedd's address file
	// (SCHEDD_ADDRESS_FILE, by default $(SPOOL)/.schedd_address) as condor
	// tools do. The whole sinful string is kept: behind a shared port, its
	// ?sock= is what reaches the schedd.
	if scheddHost := macroValue(condorCfg, "SCHEDD_HOST"); scheddHost != "" {
		scheddPort := macroValue(condorCfg, "SCHEDD_PORT")
		if scheddPort == "" {
			scheddPort = "9618"
		}
		cfg.ScheddAddr = fmt.Sprintf("%s:%s", scheddHost, scheddPort)
	} else if path := htcondor.AddressFilePath(condorCfg, "SCHEDD"); path != "" {
		if addr, err := htcondor.ReadAddressFile(path); err == nil {
			cfg.ScheddAddr = strings.TrimSpace(addr)
		}
	}

	return cfg, nil
}

// Configured reports whether the server has somewhere to listen. With neither a
// socket path nor a listen address there is nothing to serve.
func (c *ServerConfig) Configured() bool {
	return c != nil && (c.ListenAddress != "" || c.SocketPath != "")
}

func macroValue(cfg *condorconfig.Config, name string) string {
	if v, ok := cfg.Get(name); ok {
		return v
	}
	return ""
}
