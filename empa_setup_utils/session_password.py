"""One-use vendor credential input for an AiiDAlab notebook."""

import anywidget
import traitlets


class SessionPassword(anywidget.AnyWidget):
    # A saved notebook or frontend widget-manager snapshot must never contain it.
    value = traitlets.Unicode()
    _esm = """
    export function render({ model, el }) {
        const label = document.createElement("label");
        label.textContent = "ORCA Forum password ";
        const input = document.createElement("input");
        input.type = "password";
        input.autocomplete = "current-password";
        label.appendChild(input);
        el.appendChild(label);
        const commit = () => model.send({ password: input.value });
        const clear = (message) => { if (message.clear) input.value = ""; };
        input.addEventListener("change", commit);
        input.addEventListener("blur", commit);
        model.on("msg:custom", clear);
        return () => {
            input.removeEventListener("change", commit);
            input.removeEventListener("blur", commit);
            model.off("msg:custom", clear);
            input.value = "";
        };
    }
    """

    def __init__(self):
        super().__init__()
        self.on_msg(self._receive_password)

    def _receive_password(self, widget, message, buffers):
        if isinstance(message.get("password"), str):
            self.value = message["password"]

    def clear(self):
        self.value = ""
        self.send({"clear": True})
