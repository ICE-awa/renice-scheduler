package worker

import (
	"context"
	"fmt"
	clientv3 "go.etcd.io/etcd/client/v3"
	"log/slog"
)

type Registry struct {
	client *clientv3.Client
}

func NewRegistry(endpoints []string) (*Registry, error) {
	client, err := clientv3.New(clientv3.Config{
		Endpoints: endpoints,
	})
	if err != nil {
		return nil, err
	}
	return &Registry{client}, nil
}

func (r *Registry) Register(ctx context.Context, id string, addr string) (chan struct{}, error) {
	lease, err := r.client.Grant(ctx, 5)
	if err != nil {
		return nil, fmt.Errorf("failed to grant lease: %v", err)
	}

	key := "/workers/" + id
	_, err = r.client.Put(ctx, key, addr, clientv3.WithLease(lease.ID))
	if err != nil {
		return nil, fmt.Errorf("failed to register worker: %v", err)
	}

	keepAliveCh, err := r.client.KeepAlive(ctx, lease.ID)
	if err != nil {
		return nil, fmt.Errorf("failed to register keep alive: %v", err)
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
