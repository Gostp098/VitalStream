import { Component, input } from '@angular/core';

let nextId = 0;

/** Logo VitalStream : tracé ECG sur un carré en dégradé, avec ou sans le nom. */
@Component({
  selector: 'app-logo',
  standalone: true,
  template: `
    <svg class="mark" [attr.width]="size()" [attr.height]="size()" viewBox="0 0 40 40" aria-hidden="true">
      <defs>
        <linearGradient [attr.id]="gradientId" x1="0" y1="0" x2="40" y2="40" gradientUnits="userSpaceOnUse">
          <stop offset="0" stop-color="#2563eb" />
          <stop offset="1" stop-color="#0d9488" />
        </linearGradient>
      </defs>
      <rect width="40" height="40" rx="11" [attr.fill]="'url(#' + gradientId + ')'" />
      <path d="M6.5 21.5h6.2l3.1-7.5 5.4 14 3.9-10.2 2.3 3.7h6.1" fill="none" stroke="#fff"
            stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round" />
    </svg>
    @if (wordmark()) {
      <span class="wordmark" [class.on-dark]="tone() === 'dark'">
        <strong>Vital<span>Stream</span></strong>
        @if (tagline()) { <small>{{ tagline() }}</small> }
      </span>
    }
  `,
  styles: [`
    :host { display: inline-flex; align-items: center; gap: 12px; }
    .mark { flex: none; display: block; }
    .wordmark { display: flex; flex-direction: column; gap: 3px; line-height: 1; }
    .wordmark strong { font-size: 17px; font-weight: 800; letter-spacing: -0.02em; color: var(--vs-text); }
    .wordmark strong span { color: var(--vs-accent); }
    .wordmark small { font-size: 11px; font-weight: 500; color: var(--vs-text-muted); }
    .on-dark strong { color: #fff; }
    .on-dark strong span { color: #5eead4; }
    .on-dark small { color: #94a3c0; }
  `],
  host: { role: 'img', '[attr.aria-label]': '"VitalStream"' },
})
export class LogoComponent {
  readonly size = input(40);
  readonly wordmark = input(true);
  readonly tone = input<'light' | 'dark'>('light');
  readonly tagline = input('');
  readonly gradientId = `vs-logo-${nextId++}`;
}
