// Burst Rider — entrypoint. Runs the strategy in strategy.ts on the
// agent-fun/replay/v2 wire via the vendored SDK shim. The grader runs this as
// `node /bot/main.ts`; Node 22 strips the types, no build, no install.
//
// DEFAULT_PARAMS is the tuned set: launch snipe with a 30% premium cap, a
// 0.02 SOL minimum buy (so every round trip counts toward the 20-coin
// guardrail), 1–3 SOL opening buys skipped, +30% take-profit / −15% stop /
// 8%-armed trailing stop / 300-slot time limit, and probe pacing to 30 coins.
import { runBot } from './vendor/makefun-bot.ts';
import { DEFAULT_PARAMS, createStrategy } from './strategy.ts';

await runBot(createStrategy(DEFAULT_PARAMS));
