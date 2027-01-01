export default {
  fields: [
    { name: 'stream_label', label: 'workflows.name' },
    { name: 'source_wav_b64', label: 'gallery.upload', kind: 'file', max: 3000000 },
    { name: 'codec', choices: ['pcm_16k', 'pcm_24k', 'opus', 'ulaw_8000'] },
    { name: 'target_ttfa_ms', kind: 'number', min: 20, max: 180, initial: 120 },
  ],
};
