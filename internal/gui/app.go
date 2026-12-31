package appGui

import (
	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/app"
)

func StartApp() {

	a := app.New()


	w := a.NewWindow("LoadMonkey")
	
	

	w.Resize(fyne.NewSize(1200,800))

	initialScreen(w)

	w.ShowAndRun()

}
