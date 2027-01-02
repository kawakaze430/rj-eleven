export default {
  fields: [
    { name: 'episode_title', label: 'workflows.name' },
    { name: 'memory_quota_mb', kind: 'number', min: 128, max: 2048, initial: 512 },
  ],
  playback: true,
};
