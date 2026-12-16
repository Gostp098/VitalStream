import { Routes } from '@angular/router';
import { LayoutComponent } from './core/layout/layout';
import { authGuard, roleGuard } from './core/auth/guards';
import { LoginPage, SignupPage, ProfilePage, UsersPage } from './features/auth-pages';

export const routes: Routes = [
  { path: 'login', component: LoginPage },
  { path: 'signup', component: SignupPage },
  {
    path: '',
    component: LayoutComponent,
    canActivate: [authGuard],
    children: [
      {
        path: '',
        redirectTo: 'dashboard',
        pathMatch: 'full'
      },
      {
        path: 'dashboard',
        loadComponent: () =>
          import('./features/dashboard/dashboard')
            .then(m => m.DashboardComponent)
      },
      {
        path: 'patients',
        loadComponent: () =>
          import('./features/patients/patients')
            .then(m => m.Patients)
      },
      {
        path: 'patients/:id',
        loadComponent: () =>
          import('./features/patients/patient-detail')
            .then(m => m.PatientDetail)
      },
      {
        path: 'alerts',
        loadComponent: () =>
          import('./features/alerts/alerts')
            .then(m => m.AlertsComponent)
      },
      {
        path: 'monitoring',
        loadComponent: () =>
          import('./features/monitoring/monitoring')
            .then(m => m.Monitoring)
      },
      { path: 'profile', component: ProfilePage },
      { path: 'admin/users', component: UsersPage, canActivate: [roleGuard], data: { roles: ['admin'] } }
    ]
  },
  {
    path: '**',
    redirectTo: 'dashboard'
  }
];
