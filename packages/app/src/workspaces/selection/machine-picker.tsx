import { createSignal, For, Show, type ComponentProps } from "solid-js"
import { useLanguage } from "@/runtime/i18n/language"
import { useServer } from "@/runtime/server/current"
import { usePlatform } from "@/runtime/platform/platform"
import { DirectoryPickerDialog } from "./dialog"
import "./machine-picker.css"
import {
  createMachineClient,
  createRunnerSDK,
  defaultMachine,
  HOST,
  lastMachine,
  rememberMachine,
  windowsPath,
  type Runner,
} from "./machine"

type Props = Omit<ComponentProps<typeof DirectoryPickerDialog>, "machine" | "header" | "mkdir" | "sdk">

/** The directory picker with a machine drop-down: it lists Host and the connected runners and shows the chosen machine's folders. */
export function MachineDirectoryPicker(props: Props) {
  const language = useLanguage()
  const sdk = useServer().ctx.sdk
  const client = createMachineClient(sdk.http, usePlatform().fetch)
  const [runners, setRunners] = createSignal<Runner[]>([])
  const [machine, setMachine] = createSignal<string>()

  const refresh = () =>
    client.runners().then(
      (items) => {
        const list = Array.isArray(items) ? items : []
        setRunners(list)

        return list
      },
      () => {
        setRunners([])

        return []
      },
    )

  void refresh().then((list) => {
    const current = machine()

    if (current && current !== HOST && !list.some((runner) => runner.workspaceID === current)) return setMachine(HOST)

    if (!current) setMachine(defaultMachine(list.map((runner) => runner.workspaceID), lastMachine()))
  })

  return (
    <Show when={machine()} keyed>
      {(id) => {
        const runner = () => runners().find((item) => item.workspaceID === id)
        const chosen = runner()

        return (
          <DirectoryPickerDialog
            {...props}
            machine={id}
            sdk={chosen ? createRunnerSDK(sdk, client, chosen) : undefined}
            location={chosen ? { directory: chosen.roots[0], workspaceID: id } : props.location?.workspaceID ? undefined : props.location}
            start={chosen ? chosen.roots[0] : props.start}
            mkdir={(path) => client.mkdir(path, chosen?.workspaceID)}
            onSelect={(result) =>
              props.onSelect(
                chosen && result ? (Array.isArray(result) ? result.map(windowsPath) : windowsPath(result)) : result,
                chosen?.workspaceID,
              )
            }
            header={
              <select
                class="directory-picker-machine"
                aria-label={language.t("dialog.directory.machine")}
                onFocus={() => void refresh()}
                onMouseDown={() => void refresh()}
                onChange={(event) => {
                  rememberMachine(event.currentTarget.value)
                  setMachine(event.currentTarget.value)
                }}
              >
                <option value={HOST} selected={id === HOST}>{language.t("dialog.directory.machine.host")}</option>
                <For each={runners()}>{(item) => <option value={item.workspaceID} selected={item.workspaceID === id}>{item.name}</option>}</For>
              </select>
            }
          />
        )
      }}
    </Show>
  )
}
