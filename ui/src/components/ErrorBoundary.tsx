import { Component, type ErrorInfo, type ReactNode } from 'react';

interface ErrorBoundaryState {
    hasError: boolean;
    message: string;
}

export class ErrorBoundary extends Component<{ children: ReactNode }, ErrorBoundaryState> {
    override state: ErrorBoundaryState = { hasError: false, message: '' };

    static getDerivedStateFromError(error: Error): ErrorBoundaryState {
        return {
            hasError: true,
            message: error.message || 'An unexpected UI error occurred.',
        };
    }

    override componentDidCatch(_error: Error, _info: ErrorInfo) {
        // Error surfaced in fallback UI.
    }

    override render() {
        if (this.state.hasError) {
            return (
                <div data-component="error-boundary">
                    <div data-component="empty-state">
                        <div data-slot="title">Something went wrong in Kiba UI</div>
                        <div data-slot="desc">{this.state.message}</div>
                        <button
                            type="button"
                            data-component="btn"
                            data-variant="primary"
                            onClick={() => window.location.reload()}
                        >
                            Reload
                        </button>
                    </div>
                </div>
            );
        }
        return this.props.children;
    }
}
