# Bash completion for meshtastic_chat.py
# Source this file or drop it in /etc/bash_completion.d/

_meshtastic_chat() {
    local cur prev
    _init_completion || return

    case "$prev" in
        --channel)
            # no useful completion for an arbitrary integer
            return
            ;;
        --serial-dev)
            local IFS=$'\n'
            COMPREPLY=( $(compgen -G "/dev/ttyUSB*" -- "$cur")
                        $(compgen -G "/dev/ttyACM*" -- "$cur") )
            return
            ;;
    esac

    COMPREPLY=( $(compgen -W "--channel --serial-dev --vt100 --no-vt100 --help" -- "$cur") )
}

complete -F _meshtastic_chat meshtastic_chat.py
