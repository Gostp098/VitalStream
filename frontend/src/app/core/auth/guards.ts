import { inject } from '@angular/core';
import { CanActivateFn, Router } from '@angular/router';
import { map } from 'rxjs';
import { AuthService, Role } from './auth';

export const authGuard: CanActivateFn = (_route, state) => {
  const auth = inject(AuthService); const router = inject(Router);
  return auth.me().pipe(map(user => user ? true : router.createUrlTree(['/login'], { queryParams: { returnUrl: state.url } })));
};
export const roleGuard: CanActivateFn = route => {
  const auth = inject(AuthService); const router = inject(Router);
  const roles = route.data['roles'] as Role[] | undefined;
  return auth.me().pipe(map(user => user ? (!roles || roles.includes(user.role) ? true : router.createUrlTree(['/dashboard'])) : router.createUrlTree(['/login'])));
};
