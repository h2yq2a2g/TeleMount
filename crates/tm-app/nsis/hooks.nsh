!macro NSIS_HOOK_PREUNINSTALL
  nsExec::ExecToStack '"$INSTDIR\telemount.exe" --uninstall-cleanup'
  Pop $0
  Pop $1
!macroend
