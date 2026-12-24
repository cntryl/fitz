import { state } from "@askrjs/askr";
import { task, watch } from "@askrjs/askr/resources";
import { currentRoute, navigate } from "@askrjs/askr/router";
import {
  Alert,
  Block,
  Button,
  Field,
  Input,
  Label,
  PageHeader,
  Spinner,
} from "@askrjs/themes/components";
import AuthBrand from "@/components/shared/auth-brand";
import { QueryLoadingState } from "@/components/shared/query-state";
import { createSignInMutation } from "@/features/session/session-mutation";
import { createCurrentSessionQuery } from "@/features/session/session-query";
import { manageRoutePageContext } from "@/components/shared/domain-page-frame";
import { formatUnknownError } from "@/shared/errors/format";
import { formFields } from "@/shared/form-events";
import { isPresent } from "@/shared/present";
import type { DeepReadonly } from "@/shared/types";

function resolveNextTarget(next: string | null) {
  if (next?.startsWith("/") !== true || next.startsWith("//") || next.includes("\\")) {
    return "/";
  }
  for (const character of next) {
    const code = character.codePointAt(0) ?? 0;
    if (code < 32 || code === 127) return "/";
  }

  const target = new URL(next, window.location.origin);
  if (
    target.origin !== window.location.origin ||
    target.pathname.startsWith("//") ||
    target.pathname.startsWith("/api/") ||
    target.pathname === "/login" ||
    target.pathname === "/logout"
  ) {
    return "/";
  }
  return `${target.pathname}${target.search}${target.hash}`;
}

function openProvider(next: string) {
  window.location.replace(`/api/v1/session/oidc/start?${new URLSearchParams({ next })}`);
}

function renderCredentialsForm(
  pending: boolean,
  error: unknown,
  onSubmit: (event: Readonly<Event>) => void,
) {
  return (
    <Block as="form" direction="column" gap="xl" onSubmit={onSubmit}>
      <Field>
        <Label for="username-field">Username</Label>
        <Input
          id="username-field"
          name="username"
          autocomplete="username"
          required
          placeholder="root"
        />
      </Field>

      <Field>
        <Label for="password-field">Password</Label>
        <Input
          id="password-field"
          type="password"
          name="password"
          autocomplete="current-password"
          required
          placeholder="Enter your password"
        />
      </Field>

      <Button type="submit" variant="primary" width="full" aria-busy={pending} disabled={pending}>
        {pending ? "Signing in..." : "Sign in"}
      </Button>

      <div class="auth-status-shell" aria-live="assertive" aria-atomic="true">
        {isPresent(error) ? (
          <Alert variant="danger" title="Sign in failed" description={formatUnknownError(error)} />
        ) : null}
      </div>
    </Block>
  );
}

interface ProviderSignInView {
  readonly failed: boolean;
  readonly checking: boolean;
  readonly stopped: boolean;
  readonly callbackFailed: boolean;
  readonly signedOut: boolean;
  readonly refused: boolean;
  readonly retry: () => void;
  readonly signInWithProvider: () => void;
}

function renderProviderSignIn({
  failed,
  checking,
  stopped,
  callbackFailed,
  signedOut,
  refused,
  retry,
  signInWithProvider,
}: ProviderSignInView) {
  const title = failed
    ? "Could not verify your session"
    : callbackFailed
      ? "Sign in failed"
      : signedOut
        ? "Signed out"
        : refused
          ? "Your session was refused"
          : "Sign in to Fitz Admin";
  return (
    <Block direction="column" gap="xl">
      <Block direction="column" gap="md">
        <AuthBrand />
        <PageHeader title={title} />
      </Block>
      {failed ? (
        <Button onPress={retry}>Retry</Button>
      ) : checking ? (
        <QueryLoadingState layout="form" description="Checking sign-in options" />
      ) : stopped || refused ? (
        <Button
          variant="primary"
          width="full"
          onPress={() => {
            signInWithProvider();
          }}
        >
          {callbackFailed ? "Try again" : refused ? "Sign in again" : "Sign in"}
        </Button>
      ) : (
        <Spinner label="Opening sign-in provider" />
      )}
    </Block>
  );
}

function renderOpenAccess(onContinue: () => void) {
  return (
    <Alert
      variant="info"
      title="No credentials required"
      description="There is no browser account session to create while admin access is open."
      actions={<Button onPress={onContinue}>Continue to Fitz Admin</Button>}
    />
  );
}

/**
 * Whether the login page may act on the session. An answer that is already there comes
 * from the page before this one, when the session may still have been valid, so it asks
 * again. The password form acts on no answer.
 */
function confirmSession(
  currentSession: DeepReadonly<ReturnType<typeof createCurrentSessionQuery>>,
): { readonly confirmed: () => boolean; readonly askAgain: () => Promise<void> } {
  const confirmed = state(currentSession.data?.oidcEnabled !== true);
  async function askAgain() {
    confirmed.set(false);
    await currentSession.refresh();
    confirmed.set(true);
  }
  task(async () => {
    if (!confirmed()) await askAgain();
  });
  return { confirmed: () => confirmed(), askAgain };
}

export default function Login() {
  task(() => {
    manageRoutePageContext("Sign in");
  });

  const signIn = createSignInMutation();
  const currentSession = createCurrentSessionQuery();
  const { query } = currentRoute();
  const nextTarget = resolveNextTarget(query.get("next"));
  const callbackFailed = query.get("oidc_error") === "1";
  const signedOut = query.get("signed_out") === "1";
  const stopped = callbackFailed || signedOut;
  const openAccess = currentSession.data?.authRequired === false;

  const { confirmed, askAgain } = confirmSession(currentSession);
  const refused = () =>
    query.get("refused") === "1" && confirmed() && currentSession.data?.authenticated === true;

  watch(
    [
      () => confirmed() && currentSession.data?.oidcEnabled === true,
      () => currentSession.data?.authenticated === true,
      () => Boolean(currentSession.error),
      () => stopped || refused(),
      () => nextTarget,
    ] as const,
    ([enabled, authenticated, failed, paused, next]) => {
      if (!enabled || failed || paused) return;
      if (authenticated) {
        navigate(next, { history: "replace" });
      } else {
        openProvider(next);
      }
    },
  );

  const checkingOptions = currentSession.loading || !confirmed();
  if (checkingOptions || currentSession.error || currentSession.data?.oidcEnabled === true) {
    return renderProviderSignIn({
      failed: Boolean(currentSession.error),
      checking: checkingOptions,
      stopped,
      callbackFailed,
      signedOut,
      refused: refused(),
      retry: () => void askAgain(),
      signInWithProvider: () => {
        openProvider(nextTarget);
      },
    });
  }

  async function onSubmit(event: Readonly<Event>) {
    event.preventDefault();

    if (signIn.pending) return;
    const credentials = formFields(event);
    const username = credentials.get("username");
    const password = credentials.get("password");
    if (typeof username !== "string" || typeof password !== "string") return;

    try {
      await signIn.execute({ username, password });
      navigate(nextTarget, { history: "replace" });
    } catch {
      // The mutation keeps the error and the form shows it.
    }
  }

  return (
    <Block direction="column" gap="xl">
      <Block direction="column" gap="md">
        <AuthBrand />
        <PageHeader
          title={openAccess ? "Open access" : "Sign in to Fitz Admin"}
          description={
            openAccess
              ? "Admin authentication is disabled for this Fitz instance."
              : "Sign in as root with the configured root password."
          }
        />
      </Block>

      <div>
        {openAccess
          ? renderOpenAccess(() => {
              navigate(nextTarget, { history: "replace" });
            })
          : renderCredentialsForm(signIn.pending, signIn.error, (event) => void onSubmit(event))}
      </div>
    </Block>
  );
}
