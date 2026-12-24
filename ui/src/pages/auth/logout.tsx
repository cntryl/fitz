import { task } from "@askrjs/askr/resources";
import { navigate } from "@askrjs/askr/router";
import { Block, Button, PageHeader, Spinner, Text } from "@askrjs/themes/components";
import AuthBrand from "@/components/shared/auth-brand";
import { createSignOutMutation } from "@/features/session/session-mutation";
import { manageRoutePageContext } from "@/components/shared/domain-page-frame";
import { formatUnknownError } from "@/shared/errors/format";

export default function Logout() {
  const signOut = createSignOutMutation();

  task(() => {
    manageRoutePageContext("Sign out");
  });
  task(() => signOutAndRedirect());

  async function signOutAndRedirect() {
    if (signOut.pending) return;
    try {
      const result = await signOut.execute(undefined);
      navigate(result?.oidcEnabled === true ? "/login?signed_out=1" : "/login", {
        history: "replace",
      });
    } catch {
      // The mutation exposes the error and clears it on retry.
    }
  }

  const error = signOut.error;
  const title = error ? "Sign out failed" : "Signing out";
  const description = error
    ? "We could not clear your session. You may still be signed in."
    : "Clearing your Fitz Admin session.";

  return (
    <Block direction="column" gap="xl">
      <Block direction="column" gap="md">
        <AuthBrand />
        <PageHeader title={title} description={description} />
      </Block>

      <Block direction="column" align="start" gap="md" aria-live="polite" aria-atomic="true">
        {error ? (
          <Block direction="column" align="start" gap="md" role="alert">
            <Text tone="danger" size="sm">
              {formatUnknownError(error)} Your session may still be active.
            </Text>
            <Button variant="outline" onPress={() => void signOutAndRedirect()}>
              Retry
            </Button>
          </Block>
        ) : (
          <Spinner label="Signing out" />
        )}
      </Block>
    </Block>
  );
}
