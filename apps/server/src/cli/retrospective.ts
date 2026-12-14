import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Clock from "effect/Clock";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as References from "effect/References";
import { Command, Flag, GlobalFlag } from "effect/cli";

import {
  buildDailyRetrospective,
  formatDailyRetrospective,
  localDate,
  readRunEvidence,
  resolveDayWindow,
  resolveTimeZone,
} from "../retrospective/DailyRetrospective.ts";
import { authLocationFlags, resolveCliAuthConfig } from "./config.ts";
import { jsonFlag, printJson } from "./thread.ts";

export const retrospectiveCommand = Command.make("retrospective", {
  ...authLocationFlags,
  json: jsonFlag,
  date: Flag.String("date").pipe(
    Flag.withDescription("Local calendar day to review, as YYYY-MM-DD. Default: today."),
    Flag.optional,
  ),
  timeZone: Flag.String("time-zone").pipe(
    Flag.withDescription("IANA time zone that defines the day. Default: this machine's zone."),
    Flag.optional,
  ),
}).pipe(
  Command.withDescription(
    "Report the day's finished runs on this machine: faults, successes, evidence and proposed lessons. Changes no database content; applies nothing.",
  ),
  Command.withHandler(
    Effect.fn("cli.retrospective")(
      function* (flags) {
        const timeZone = Option.getOrElse(
          flags.timeZone,
          () => Intl.DateTimeFormat().resolvedOptions().timeZone,
        );
        // Validate the zone first: deriving today's date from an unknown zone would throw.
        const zone = yield* resolveTimeZone(timeZone);
        const nowMs = yield* Clock.currentTimeMillis;
        const window = yield* resolveDayWindow(
          Option.getOrElse(flags.date, () => localDate(nowMs, zone)),
          timeZone,
        );
        const config = yield* resolveCliAuthConfig(flags, yield* GlobalFlag.LogLevel, {
          quietLogs: true,
          prepareDirectories: false,
        });
        const fs = yield* FileSystem.FileSystem;
        // Read-only connection: no setup, no migrations, no content changes, whether or not a server
        // runs. SQLite may add WAL sidecar files so uncheckpointed server writes stay visible.
        const evidence = (yield* fs.exists(config.dbPath))
          ? yield* readRunEvidence(window).pipe(
              Effect.provide(NodeSqliteClient.layer({ filename: config.dbPath, readonly: true })),
              Effect.provideService(References.MinimumLogLevel, "Error"),
            )
          : { events: [], projected: [], eventLogPrunedThroughSequence: 0 };
        const report = buildDailyRetrospective(
          window,
          evidence.events,
          evidence.projected,
          evidence.eventLogPrunedThroughSequence,
        );
        if (flags.json) return yield* printJson(report);
        yield* Console.log(formatDailyRetrospective(report));
      },
      Effect.tapError((error) => Console.error(error.message)),
    ),
  ),
);
