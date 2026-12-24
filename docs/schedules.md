# Schedules

Make a Flow every minute, on weekdays at nine, or once next Tuesday. The server keeps the schedule, so
there is no cron to look after, and no machine that must be up at nine.

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

{:ok, schedule} =
  FerricStore.SDK.Flow.schedule_create(client, %{
    id: "daily-report",
    cron: "0 9 * * MON-FRI",
    timezone: "Europe/Rome",
    overwrite: true,
    target: %{type: "report", payload: "sales"}
  })

{:ok, next} = DateTime.from_unix(schedule["next_run_at_ms"], :millisecond)
IO.puts("next report: #{next}")

# A worker does the reports, like any other work.
reports = FerricStore.Queue.new(client, "report")

{:ok, _worker} =
  FerricStore.Queue.Worker.start_link(
    queue: reports,
    handler: fn _job -> MyApp.Reports.build() end
  )
```

A schedule runs nothing. Each time it is due it makes one Flow, its *target*, and workers claim that. So
retries, the history and everything else work as for other Flows.

For one piece of work at a later time you need no schedule: give the Flow a `:run_at_ms`.

## When

| Field | Means |
| --- | --- |
| `cron: "0 9 * * MON-FRI"` | minute, hour, day of month, month, day of week |
| `every_ms: 60_000` | again and again, this far apart; from `:start_at_ms`, if you give one |
| `at_ms: time` | once, at this time |
| `delay_ms: 5_000` | once, this long from now |

Give exactly one of them. `:timezone` is for `:cron` and follows summer time. `:end_at_ms` and `:max_fires`
end a schedule by themselves.

## Create it when the application starts

`overwrite: true` replaces a schedule with the same id. Without it a second `schedule_create/3` is
refused, and your application would not start twice. So call it at every start, and the schedule is what
the code says. Take a schedule out of the code *and* delete it:

```elixir
{:ok, _schedule} =
  FerricStore.SDK.Flow.schedule_create(client, %{
    id: "old-report",
    every_ms: 3_600_000,
    target: %{type: "old_report"}
  })

{:ok, "OK"} = FerricStore.SDK.Flow.schedule_delete(client, %{id: "old-report"})
```

## When the last one has not ended

A report that takes two hours, and is due every hour. `:overlap_policy` decides:

| `:overlap_policy` | |
| --- | --- |
| `"allow"` | makes the next Flow all the same. What you get unless you say otherwise. |
| `"skip"` | leaves this time out. |
| `"queue_after_previous"` | makes it when the last one has ended. At most one waits. |

```elixir
{:ok, _schedule} =
  FerricStore.SDK.Flow.schedule_create(client, %{
    id: "mailbox",
    every_ms: 60_000,
    overlap_policy: "skip",
    overwrite: true,
    target: %{type: "check_mail"}
  })
```

## When the server was down

A schedule with `:every_ms` that missed some times makes **one** Flow when the server is back, not one
for every time that it missed. `"coalesced_count"` says how many it left out. A `:cron` schedule goes
through its times one after the other.

## Look, stop, run now

```elixir
{:ok, _schedule} =
  FerricStore.SDK.Flow.schedule_create(client, %{
    id: "backup",
    cron: "0 3 * * *",
    target: %{type: "backup"}
  })

# All schedules that are on, the soonest first.
{:ok, schedules} = FerricStore.SDK.Flow.schedule_list(client)
for schedule <- schedules, do: {schedule["id"], schedule["next_run_at_ms"], schedule["fire_count"]}

# The disk is full: stop until somebody has made room.
{:ok, %{"state" => "paused"}} = FerricStore.SDK.Flow.schedule_pause(client, %{id: "backup"})
{:ok, %{"state" => "active"}} = FerricStore.SDK.Flow.schedule_resume(client, %{id: "backup"})

# A "run now" button.
{:ok, %{"target_id" => flow_id}} = FerricStore.SDK.Flow.schedule_fire(client, %{id: "backup"})
%{"type" => "backup"} = FerricStore.Flow.get(client, flow_id)
```

If the server cannot work out the next time of a schedule, its state is `"failed"`, and
`"last_planning_error"` says why. Every field is explained at `FerricStore.SDK.Flow.schedule_get/3`.
