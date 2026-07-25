```bash
PRIMARY_BEFORE=$(kubectl get pod -n renice-scheduler \
  -l cnpg.io/cluster=renice-scheduler-postgres,cnpg.io/instanceRole=primary \
  -o jsonpath='{.items[0].metadata.name}')

echo "$PRIMARY_BEFORE"
```
```text
renice-scheduler-postgres-1
```

```bash
kubectl exec -n renice-scheduler "$PRIMARY_BEFORE" -- \
  psql -U postgres -d postgres -c \
  "SELECT application_name, state, sync_state FROM pg_stat_replication;"
```
```text
Defaulted container "postgres" out of: postgres, bootstrap-controller (init)
      application_name       |   state   | sync_state 
-----------------------------+-----------+------------
 renice-scheduler-postgres-2 | streaming | quorum
 renice-scheduler-postgres-3 | streaming | quorum
(2 rows)
```

```bash
date -Ins
kubectl delete pod -n renice-scheduler "$PRIMARY_BEFORE"
```
```text
2026-07-25T15:10:09,227497800+08:00
```

```bash
kubectl get cluster -n renice-scheduler -w
```
```text
NAME                        AGE     INSTANCES   READY   STATUS                                       PRIMARY
renice-scheduler-postgres   6m32s   3           2       Waiting for the instances to become active   renice-scheduler-postgres-2
renice-scheduler-postgres   6m34s   3           2       Waiting for the instances to become active   renice-scheduler-postgres-2
renice-scheduler-postgres   6m34s   3           2       Waiting for the instances to become active   renice-scheduler-postgres-2
renice-scheduler-postgres   6m43s   3           3       Waiting for the instances to become active   renice-scheduler-postgres-2
renice-scheduler-postgres   6m43s   3           3       Cluster in healthy state                     renice-scheduler-postgres-2
```

```bash
PRIMARY_AFTER=$(kubectl get pod -n renice-scheduler \
  -l cnpg.io/cluster=renice-scheduler-postgres,cnpg.io/instanceRole=primary \
  -o jsonpath='{.items[0].metadata.name}')

echo "$PRIMARY_BEFORE -> $PRIMARY_AFTER"
kubectl get lease -n renice-scheduler renice-scheduler-postgres
```
```text
renice-scheduler-postgres-1 -> renice-scheduler-postgres-2

NAME                        HOLDER                        AGE
renice-scheduler-postgres   renice-scheduler-postgres-2   7m2s
```