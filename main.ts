// Flush-then-surge rider for the pump.fun 6H paper bot sprint (agent-fun/replay/v2).
// The grader runs `node /bot/main.ts`; the strategy lives in strategy.ts and the SDK shim is
// the kit's vendor file, copied unchanged into vendor/agentfun-bot.ts.
// Strategy: buy the organic recovery after a bundled launch flushes, pyramid into strength
// only, exit whole on stop / trail / fade / time. Guardrail probes keep fills and coins on
// pace. Diagnostics go to stderr only — stdout carries replies, never logs.

import { runBot } from './vendor/agentfun-bot.ts';
import { createStrategy, DEFAULT_PARAMS } from './strategy.ts';

const bot = createStrategy(DEFAULT_PARAMS);

await runBot({
  ...bot,
  onHello(state) {
    console.error(
      `flush-then-surge rider: capital ${state.hello.capital.lamports} lamports, ` +
        `max ${state.hello.caps.max_open_positions} open positions, ` +
        `stake ${DEFAULT_PARAMS.stakeSol} SOL per position`,
    );
  },
});
