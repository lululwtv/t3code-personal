import { mFallback, msg, type M } from "gt-i18n";

export const goalLoopCommandHelp = (resolve: M = mFallback): string =>
  resolve(
    msg("Enter an objective and a Done when: condition, or use status, pause, resume, or cancel."),
  );
