# Conduit Connector for <!-- readmegen:name -->Influxdb<!-- /readmegen:name -->

[Conduit](https://conduit.io) connector for <!-- readmegen:name -->Influxdb<!-- /readmegen:name -->.

<!-- readmegen:description -->
Source and destination connector for InfluxDB.<!-- /readmegen:description -->

## Source

A source connector pulls data from InfluxDB and pushes it to
downstream resources via Conduit.

### Position, resume and late writes

The source reads each measurement in time order, across every field and series; the points of one timestamp are emitted
in a fixed order. Every poll re-reads a window of `lookback` (default `5m`) behind the newest point it has read, so a
point written late with an older timestamp inside that window is still read. While the source runs, it remembers the
points it emitted in that window, in memory only, and does not emit them again. That memory is about 140 bytes per
point (measured), so a 5m window at 1,000 points a second holds about 42 MB per measurement; `lookback.maxPoints`
(default 200,000) caps it, and past the cap the source stops with `influxdb.source.lookback_window_too_large`: shorten
`lookback`, or split the data across more measurements.

The position holds, per measurement, the newest point time and the points emitted at exactly that time (at most
`cursor.maxPointsPerTimestamp`, default 1,000; past it the source stops with `influxdb.source.cursor_too_large`). After a
restart the source re-reads the window behind that time: points emitted before the restart and inside the window are
emitted again (at-least-once), and no point that was not emitted is skipped.

**You must declare how late points can be written.** Set `ordering.guarantee: within-lookback` to declare that every
point is written no later than `lookback` behind the newest point of its measurement that the source has read. Without it
the source refuses to start (`influxdb.source.ordering_undeclared`, or a configuration error). A point written later than
that, with a timestamp older than the window, is outside the guarantee and is never read: size `lookback` to the latest a
write can arrive in your system (edge buffers, batch backfills, replays). A longer `lookback` covers later writes; each
poll then re-reads more points, the window takes more memory, and a restart re-emits more points.

Positions written by v0.1.0 hold only a timestamp. That version read one field at a time, so records of other fields
older than that timestamp may never have been read, and resuming from it can skip them. The source refuses such a
position with `influxdb.source.position_v1_unverifiable`. Start the source with no position (delete and recreate the
pipeline): the source then reads each measurement from the beginning, and records already delivered are delivered again.
v0.1.0 cannot read a v0.2.0 position (it panics on it), so going back to v0.1.0 also needs the position reset.

A record out of time order in a query result stops the source with `influxdb.source.results_out_of_order` instead of
continuing.

### Configuration

<!-- readmegen:source.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "influxdb"
        type: source
        settings:
          # Bucket specifies the InfluxDB bucket for reading or writing data.
          # Type: string
          # Required: yes
          bucket: ""
          # Measurement typically tracks one kind of metric over time similar to
          # a table. Here we have measurement and its unique key field in map.
          # Type: string
          # Required: yes
          measurements.*: ""
          # Declares how points reach InfluxDB relative to the source:
          # within-lookback means every point is written no later than lookback
          # behind the newest point of its measurement the source has read. A
          # point written later than that is never read. Required.
          # Type: string
          # Required: yes
          ordering.guarantee: ""
          # Org is an organization name or ID.
          # Type: string
          # Required: yes
          org: ""
          # Token is used to authenticate API access.
          # Type: string
          # Required: yes
          token: ""
          # Url is the remote influxdb host for api calls.
          # Type: string
          # Required: yes
          url: ""
          # The most points of one measurement the source accepts at exactly the
          # same timestamp. The position carries the identity of every point
          # emitted at the newest timestamp, so each record's position grows
          # with it: about 35 bytes per point. Past the cap the source stops
          # with influxdb.source.cursor_too_large instead of growing without
          # bound.
          # Type: int
          # Required: no
          cursor.maxPointsPerTimestamp: "1000"
          # How far back from the newest point it has read the source re-reads
          # on every poll, to catch points written late with an older timestamp.
          # A point written later than this behind the newest point read is
          # never read (see ordering.guarantee). A longer lookback covers later
          # writes; it costs re-read work on every poll and memory for the
          # points of one window (see lookback.maxPoints), not position size.
          # Type: duration
          # Required: no
          lookback: "5m"
          # The most points of one measurement the source keeps in memory for
          # one lookback window. Past it the source stops with
          # influxdb.source.lookback_window_too_large: shorten lookback, or
          # split the data across more measurements.
          # Type: int
          # Required: no
          lookback.maxPoints: "200000"
          # This period is used by workers to poll for new data at regular
          # intervals.
          # Type: duration
          # Required: no
          pollingPeriod: "5s"
          # The number of times a measurement's query is retried, one
          # pollingPeriod apart, after it fails. The count resets after a
          # successful poll. When the retries are used up, the source stops the
          # pipeline with influxdb.source.polling_stopped. With the default 0,
          # the first failed query stops the pipeline.
          # Type: int
          # Required: no
          retries: "0"
          # Maximum delay before an incomplete batch is read from the source.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0"
          # Maximum size of batch before it gets read from the source.
          # Type: int
          # Required: no
          sdk.batch.size: "0"
          # Specifies whether to use a schema context name. If set to false, no
          # schema context name will be used, and schemas will be saved with the
          # subject name specified in the connector (not safe because of name
          # conflicts).
          # Type: bool
          # Required: no
          sdk.schema.context.enabled: "true"
          # Schema context name to be used. Used as a prefix for all schema
          # subject names. If empty, defaults to the connector ID.
          # Type: string
          # Required: no
          sdk.schema.context.name: ""
          # Whether to extract and encode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # The subject of the key schema. If the record metadata contains the
          # field "opencdc.collection" it is prepended to the subject name and
          # separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.key.subject: "key"
          # Whether to extract and encode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
          # The subject of the payload schema. If the record metadata contains
          # the field "opencdc.collection" it is prepended to the subject name
          # and separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.payload.subject: "payload"
          # The type of the payload schema.
          # Type: string
          # Required: no
          sdk.schema.extract.type: "avro"
```
<!-- /readmegen:source.parameters.yaml -->

## Destination

A destination connector pushes data from upstream resources to InfluxDB via Conduit.

### Configuration

<!-- readmegen:destination.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "influxdb"
        type: destination
        settings:
          # Bucket specifies the InfluxDB bucket for reading or writing data.
          # Type: string
          # Required: yes
          bucket: ""
          # Org is an organization name or ID.
          # Type: string
          # Required: yes
          org: ""
          # Token is used to authenticate API access.
          # Type: string
          # Required: yes
          token: ""
          # Url is the remote influxdb host for api calls.
          # Type: string
          # Required: yes
          url: ""
          # Measurement is the measurement name to insert data into.
          # Type: string
          # Required: no
          measurement: "{{ index .Metadata \"opencdc.collection\" }}"
          # Maximum delay before an incomplete batch is written to the
          # destination.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0"
          # Maximum size of batch before it gets written to the destination.
          # Type: int
          # Required: no
          sdk.batch.size: "0"
          # Allow bursts of at most X records (0 or less means that bursts are
          # not limited). Only takes effect if a rate limit per second is set.
          # Note that if `sdk.batch.size` is bigger than `sdk.rate.burst`, the
          # effective batch size will be equal to `sdk.rate.burst`.
          # Type: int
          # Required: no
          sdk.rate.burst: "0"
          # Maximum number of records written per second (0 means no rate
          # limit).
          # Type: float
          # Required: no
          sdk.rate.perSecond: "0"
          # The format of the output record. See the Conduit documentation for a
          # full list of supported formats
          # (https://conduit.io/docs/using/connectors/configuration-parameters/output-format).
          # Type: string
          # Required: no
          sdk.record.format: "opencdc/json"
          # Options to configure the chosen output record format. Options are
          # normally key=value pairs separated with comma (e.g.
          # opt1=val2,opt2=val2), except for the `template` record format, where
          # options are a Go template.
          # Type: string
          # Required: no
          sdk.record.format.options: ""
          # Whether to extract and decode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # Whether to extract and decode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
```
<!-- /readmegen:destination.parameters.yaml -->

## Development

- To install the required tools, run `make install-tools`.
- To generate code (mocks, re-generate `connector.yaml`, update the README,
  etc.), run `make generate`.

## How to build?

Run `make build` to build the connector.

## Testing

Run `make test` to run all the unit tests. Run `make test-integration` to run
the integration tests.

The Docker compose file at `test/docker-compose.yml` can be used to run the
required resource locally.

## How to release?

The release is done in two steps:

- Bump the version in [connector.yaml](/connector.yaml). This can be done
  with [bump_version.sh](/scripts/bump_version.sh) script, e.g.
  `scripts/bump_version.sh 2.3.4` (`2.3.4` is the new version and needs to be a
  valid semantic version). This will also automatically create a PR for the
  change.
- Tag the connector, which will kick off a release. This can be done
  with [tag.sh](/scripts/tag.sh).


![scarf pixel](https://static.scarf.sh/a.png?x-pxid=)
