import { state } from "@askrjs/askr";
import { CheckIcon, CopyIcon } from "@askrjs/lucide";
import { Button } from "@askrjs/themes/components";

export default function CopyTextButton({ label, text }: { label: string; text: string }) {
  const copiedText = state<string | null>(null);
  const copied = copiedText() === text;

  async function copyText() {
    if (!navigator.clipboard) return;

    try {
      await navigator.clipboard.writeText(text);
      copiedText.set(text);
    } catch {
      copiedText.set(null);
    }
  }

  return (
    <Button
      type="button"
      size="icon"
      variant="ghost"
      aria-label={copied ? `${label} copied` : label}
      title={copied ? `${label} copied` : label}
      onPress={() => void copyText()}
    >
      {copied ? (
        <CheckIcon size={14} aria-hidden="true" />
      ) : (
        <CopyIcon size={14} aria-hidden="true" />
      )}
    </Button>
  );
}
