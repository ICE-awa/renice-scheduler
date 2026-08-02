package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type Registry struct {
	client *clientv3.Client
}

const defaultEtcdDialTimeout = 5 * time.Second

func NewRegistry(endpoints []string) (*Registry, error) {
	client, err := clientv3.New(clientv3.Config{
		Endpoints:        endpoints,
		DialTimeout:      defaultEtcdDialTimeout,
		RejectOldCluster: true,
	})
	if err != nil {
		return nil, err
	}
	return &Registry{client}, nil
}

func waitContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (r *Registry) Run(
	ctx context.Context,
	id string,
	addr string,
	onRegistrationChange func(bool),
) error {
	notifyRegistrationChange := func(registered bool) {
		if onRegistrationChange != nil {
			onRegistrationChange(registered)
		}
	}
	notifyRegistrationChange(false)
	defer notifyRegistrationChange(false)

	for {
		lost, err := r.Register(ctx, id, addr)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}

			slog.Warn("failed to register worker",
				slog.String("id", id),
				slog.String("error", err.Error()),
			)

			if !waitContext(ctx, time.Second) {
				return ctx.Err()
			}
			continue
		}

		slog.Info("worker registered",
			slog.String("id", id),
			slog.String("addr", addr),
		)
		notifyRegistrationChange(true)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-lost:
			notifyRegistrationChange(false)
			slog.Warn("worker lease lost",
				slog.String("id", id),
			)
		}
	}
}

func (r *Registry) Register(ctx context.Context, id string, addr string) (chan struct{}, error) {
	lease, err := r.client.Grant(ctx, 5)
	if err != nil {
		return nil, fmt.Errorf("failed to grant lease: %w", err)
	}

	key := "/workers/" + id
	_, err = r.client.Put(ctx, key, addr, clientv3.WithLease(lease.ID))
	if err != nil {
		return nil, fmt.Errorf("failed to register worker: %w", err)
	}

	keepAliveCh, err := r.client.KeepAlive(ctx, lease.ID)
	if err != nil {
		return nil, fmt.Errorf("failed to register keep alive: %w", err)
	}

	lost := make(chan struct{})
	go func() {
		defer close(lost)
		for range keepAliveCh {
		}
		slog.Info("keep alive lost for worker",
			slog.String("id", id),
		)
	}()

	return lost, nil
}

func (r *Registry) Deregister(ctx context.Context, id string) {
	r.client.Delete(ctx, "/workers/"+id)
}

func (r *Registry) Close() error {
	return r.client.Close()
}
