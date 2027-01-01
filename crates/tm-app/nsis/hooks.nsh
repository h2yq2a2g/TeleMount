!macro NSIS_HOOK_PREUNINSTALL
  ${If} $UpdateMode <> 1
    nsExec::ExecToStack '"$INSTDIR\telemount.exe" --uninstall-cleanup'
    Pop $0
    Pop $1
  ${EndIf}
!macroend
