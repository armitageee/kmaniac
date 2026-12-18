package app

import (
	tea "charm.land/bubbletea/v2"

	"github.com/armitageee/kmaniac/internal/config"
)

func Run(configPath, contextName string) error {
	if configPath == "" {
		configPath = config.DefaultPath()
	}
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	program := tea.NewProgram(NewModel(cfg, contextName))
	_, err = program.Run()
	return err
}
