"""CSRF-exempt login view for development use."""
from django.contrib.auth.views import LoginView
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_exempt


@method_decorator(csrf_exempt, name='dispatch')
class CsrfExemptLoginView(LoginView):
    """Login view with CSRF exemption for development."""
    pass
