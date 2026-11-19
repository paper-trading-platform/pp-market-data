package main

import (
	"context"

	"github.com/paper-trading-platform/pp-market-data/tick-writer/internal/consume"
)

type nopHandler struct{}

func (nopHandler) Handle(context.Context, []consume.Tick) error { return nil }

func registeredHandlersForTest() []consume.Handler { return []consume.Handler{nopHandler{}} }
