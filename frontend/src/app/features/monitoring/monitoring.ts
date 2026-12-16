import { Component, DestroyRef, PLATFORM_ID, computed, inject, signal } from '@angular/core';
import { isPlatformBrowser } from '@angular/common';
import { DatePipe, DecimalPipe, KeyValuePipe } from '@angular/common';
import { ApiService, PipelineHealth } from '../../core/services/api';
import { ChartComponent } from '../../shared/charts/chart';
import { NEUTRAL, ago, utcTime } from '../../shared/charts/colors';

const SERVICE_LABELS: Record<string, string> = {
  simulator: 'Simulateur', kafka: 'Kafka', spark: 'Spark Streaming', mongodb: 'MongoDB',
  logstash: 'Logstash', elasticsearch: 'Elasticsearch', kibana: 'Kibana',
};
const QUERY_LABELS: Record<string, string> = {
  agg_1m: 'Agrégats 1 min', agg_5m: 'Agrégats 5 min',
  alerts_raw_dlq: 'Détection (seuils, Z-score) + DLQ', alerts: 'Anti-rafale → alertes',
};
const DLQ_LABELS: Record<string, string> = {
  invalid_json_or_event: 'JSON invalide', missing_or_invalid_required_field: 'Champ obligatoire manquant',
  invalid_timestamp: 'Horodatage invalide', measurement_out_of_range: 'Mesure hors plage physiologique',
  invalid_blood_pressure_order: 'TA systolique ≤ diastolique', invalid_scenario: 'Scénario inconnu',
};

/** Santé du pipeline : débit, micro-batches Spark, lag Logstash, DLQ, état des services. */
@Component({
  selector: 'app-monitoring', standalone: true,
  imports: [DecimalPipe, DatePipe, KeyValuePipe, ChartComponent],
  templateUrl: './monitoring.html', styleUrl: './monitoring.scss',
})
export class Monitoring {
  private readonly api = inject(ApiService);
  readonly health = signal<PipelineHealth | null>(null);
  readonly error = signal('');
  readonly serviceOrder = ['simulator', 'kafka', 'spark', 'mongodb', 'logstash', 'elasticsearch', 'kibana'];
  readonly serviceLabels = SERVICE_LABELS;
  readonly queryLabels = QUERY_LABELS;
  readonly ago = ago;

  readonly lastMinute = computed(() => {
    const rows = this.health()?.events_per_minute ?? [];
    return rows.length > 1 ? rows[rows.length - 2].events : 0;   // dernière minute complète
  });
  readonly totalLag = computed(() => Object.values(this.health()?.kafka.logstash_lag ?? {}).reduce((a, b) => a + b, 0));
  readonly upCount = computed(() => Object.values(this.health()?.services ?? {}).filter(s => s.status === 'up').length);
  readonly dlqReasons = computed(() => Object.entries(this.health()?.kafka.dlq_reasons ?? {})
    .map(([reason, n]) => ({ reason, label: DLQ_LABELS[reason] ?? reason, n })).sort((a, b) => b.n - a.n));

  readonly rateChart = computed(() => {
    const rows = this.health()?.events_per_minute ?? [];
    return {
      type: 'bar' as const,
      data: { labels: rows.map(r => utcTime(r.minute)),
              datasets: [{ label: 'Événements / min', data: rows.map(r => r.events), backgroundColor: NEUTRAL.blue }] },
      options: {
        plugins: { legend: { display: false } },
        scales: { x: { grid: { display: false }, ticks: { maxTicksLimit: 12, maxRotation: 0 }, title: { display: true, text: 'Minute (UTC)' } },
                  y: { beginAtZero: true, grid: { color: NEUTRAL.grid }, title: { display: true, text: 'Événements lus dans vitals.raw / min' } } },
      },
    };
  });

  readonly batchChart = computed(() => {
    const q = this.health()?.queries ?? {};
    const keys = Object.keys(q).sort();
    return {
      type: 'bar' as const,
      data: { labels: keys.map(k => QUERY_LABELS[k] ?? k),
              datasets: [
                { label: 'Moyenne 15 min', data: keys.map(k => q[k].avg_duration_ms / 1000), backgroundColor: NEUTRAL.blue },
                { label: 'Maximum 15 min', data: keys.map(k => q[k].max_duration_ms / 1000), backgroundColor: NEUTRAL.grey },
              ] },
      options: {
        indexAxis: 'y',
        plugins: { legend: { position: 'top', align: 'end' } },
        scales: { x: { beginAtZero: true, grid: { color: NEUTRAL.grid }, title: { display: true, text: 'Durée du micro-batch (s)' } },
                  y: { grid: { display: false } } },
      },
    };
  });

  constructor() {
    this.refresh();
    if (isPlatformBrowser(inject(PLATFORM_ID))) {          // pas de minuteur pendant un rendu serveur
      const timer = setInterval(() => this.refresh(), 30_000);
      inject(DestroyRef).onDestroy(() => clearInterval(timer));
    }
  }

  refresh(): void {
    this.api.pipelineHealth().subscribe({
      next: h => { this.health.set(h); this.error.set(''); },
      error: e => this.error.set(e.error?.detail || 'API indisponible'),
    });
  }
}
