package appGui

import (
	"fmt"
	"image/color"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/canvas"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/widget"
)

func initialScreen(w fyne.Window) {

	bg:=canvas.NewRectangle(
		 color.RGBA{R: 35, G: 40, B: 50, A: 255},
	)

title:=widget.NewLabel("Loadmonkey v1")

startButton:=widget.NewButton("Start Test",func (){
	fmt.Println("Test started")
})

stopButton:=widget.NewButton("Stop Test",func (){
	fmt.Println("Test stopped")
})

statusLabel:=widget.NewLabel("Idle/Running")

rightControl:=container.NewHBox(statusLabel,startButton,stopButton)

header:=container.NewBorder(nil,nil,title,rightControl)

styledHeader:=container.NewStack(bg,header)

layout:=container.NewBorder(styledHeader,nil,nil,nil,nil)


w.SetContent(layout)

}
