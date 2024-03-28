package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"golang.org/x/sync/errgroup"
)

func bindToOperatingSystemSignalContext(
	ctx context.Context,
	start func() error,
	deferred func() error,
) error {
	ctx, cancel := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer cancel()

	wg, ctx := errgroup.WithContext(ctx)
	wg.Go(func() (err error) {
		if err = start(); err != nil {
			return err
		}
		cancel()
		return nil
	})
	wg.Go(func() error {
		<-ctx.Done()
		return deferred()
	})
	return wg.Wait()
}
