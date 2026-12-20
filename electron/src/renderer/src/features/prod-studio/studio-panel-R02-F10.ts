export default {
  fields: [
    { name: 'operation', choices: ['llm', 'tts'], initial: 'llm' },
    { name: 'max_cost_usd', kind: 'number', min: 0, max: 100, step: 0.001, initial: 0.05 },
    { name: 'max_latency_ms', kind: 'number', min: 1, initial: 500 },
  ],
  playback: true,
};
