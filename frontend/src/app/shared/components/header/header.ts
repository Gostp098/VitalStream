import { Component, inject } from '@angular/core';
import { NavigationEnd, Router, RouterLink } from '@angular/router';
import { filter } from 'rxjs';
import { AuthService } from '../../../core/auth/auth';

@Component({
  selector: 'app-header',
  standalone: true,
  imports: [RouterLink],
  templateUrl: './header.html',
  styleUrl: './header.scss'
})
export class HeaderComponent {
  private readonly router = inject(Router);
  readonly auth = inject(AuthService);
  title = 'Tableau de bord';

  constructor() {
    this.updateTitle(this.router.url);
    this.router.events.pipe(filter((event): event is NavigationEnd => event instanceof NavigationEnd))
      .subscribe(event => this.updateTitle(event.urlAfterRedirects));
  }

  private updateTitle(url: string): void {
    const path = url.split('?')[0];
    this.title = path.startsWith('/patients') ? 'Patients'
      : path.startsWith('/alerts') ? 'Alertes'
      : path.startsWith('/monitoring') ? 'Monitoring'
      : path.startsWith('/profile') ? 'Mon profil'
      : path.startsWith('/admin/users') ? 'Utilisateurs'
      : 'Tableau de bord';
  }
  initials(name: string): string {
    return name.split(/\s+/).filter(Boolean).slice(0, 2).map(part => part[0].toUpperCase()).join("");
  }

  logout(): void { this.auth.logout(); }
}
