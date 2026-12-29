package appGui

import (
	"fmt"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/app"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/widget"
)

func StartApp() {

	a := app.New()

	w := a.NewWindow("LoadMonkey")

	w.Resize(fyne.NewSize(1200,800))

	button := widget.NewButton("Click", func() {
		fmt.Println("Clicked button")
	})

	label := widget.NewLabel("Welcome")

	// main content vbox
	content:=container.NewVBox(label, button)

	w.SetContent(content)

	w.ShowAndRun()

}
