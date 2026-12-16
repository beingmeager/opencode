import { Button } from "@opencode/ui/button"
import { TextInput } from "@opencode/ui/text-input"
import { createSignal } from "solid-js"
import { useLanguage } from "@/runtime/i18n/language"
import { showToast } from "@/shell/notifications/toast"

/** A name field and button that make a folder under the tree's root on the selected machine. */
export function NewFolder(props: { root: string; create: (path: string) => Promise<unknown>; onCreated: (path: string) => void }) {
  const language = useLanguage()
  const [name, setName] = createSignal("")

  const submit = async () => {
    const value = name().trim()

    if (!value || !props.root) return
    const path = `${props.root.replace(/[\\/]+$/, "")}/${value}`

    try {
      await props.create(path)
      setName("")
      props.onCreated(path)
    } catch {
      showToast({ variant: "error", title: language.t("common.requestFailed") })
    }
  }

  return (
    <form
      class="directory-picker-new-folder"
      onSubmit={(event) => {
        event.preventDefault()
        void submit()
      }}
    >
      <TextInput
        value={name()}
        placeholder={language.t("dialog.directory.newFolder")}
        aria-label={language.t("dialog.directory.newFolder")}
        autocomplete="off"
        spellcheck={false}
        onInput={(event) => setName(event.currentTarget.value)}
      />
      <Button type="submit" size="small" variant="neutral" disabled={!name().trim()}>
        {language.t("dialog.directory.newFolder.create")}
      </Button>
    </form>
  )
}
