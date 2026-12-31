package appGui

import (
	"fmt"
	"image/color"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/canvas"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/widget"
)

func topBar(w fyne.Window) fyne.CanvasObject {
	bg := canvas.NewRectangle(
		color.RGBA{R: 35, G: 40, B: 50, A: 255},
	)

	title := widget.NewLabel("Loadmonkey v1")

	startButton := widget.NewButton("Start Test", func() {
		fmt.Println("Test started")
	})

	stopButton := widget.NewButton("Stop Test", func() {
		fmt.Println("Test stopped")
	})

	statusLabel := widget.NewLabel("Idle/Running")

	rightControl := container.NewHBox(statusLabel, startButton, stopButton)

	header := container.NewBorder(nil, nil, title, rightControl)

	styledHeader := container.NewStack(bg, header)

	layout := container.NewBorder(styledHeader, nil, nil, nil, nil)

	return layout
}

func middlePart(w fyne.Window) fyne.CanvasObject {

testConfigBox := container.NewVBox(
    widget.NewLabel("Test Configuration"),
	testConfigForm(nil),

    container.NewCenter(
        widget.NewButton("Button 1", func() {
            fmt.Println("Pressed")
        }),
    ),
)

graphBox := container.NewVBox(
    widget.NewLabel("Requests Analysis"),

    container.NewCenter(
        widget.NewButton("Button 1", func() {
            fmt.Println("Pressed")
        }),
    ),
)

	spacer := canvas.NewRectangle(color.Transparent)
	spacer.SetMinSize(fyne.NewSize(0, 25))

	mainBox := container.NewGridWithColumns(2, withBorder(testConfigBox), withBorder(graphBox))

	content := container.NewVBox(spacer, mainBox)

	return content

}

func initialScreen(w fyne.Window) {

	topContent := topBar(w)
	middleContent := middlePart(w)

	finalContent := container.NewBorder(topContent, nil, nil, nil, middleContent)

	w.SetContent(finalContent)
}
