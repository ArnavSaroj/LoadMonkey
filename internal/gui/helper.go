package appGui

import (
	"image/color"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/canvas"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/widget"
)

//helper func to direclty add border
func withBorder(content fyne.CanvasObject) fyne.CanvasObject {
    border := canvas.NewRectangle(color.Transparent)
    border.StrokeColor = color.White
    border.StrokeWidth = 2

    return container.NewStack(
        border,
        container.NewPadded(content),
    )
}

func testConfigForm(content fyne.CanvasObject)fyne.CanvasObject{

url:=widget.NewEntry()
requestBody:=widget.NewMultiLineEntry()
concurrency:=widget.NewEntry()
httpsMethod:=widget.NewSelect([]string {"GET","POST","DELETE","PUT"},nil)
homeRegion:=widget.NewSelect([]string {"IND","USA","EUR"},nil)
rampConfig:=widget.NewSelect([]string {"GET","POST","PUT","DELETE"},nil)
totalTime:=widget.NewEntry()
authHeader:=widget.NewMultiLineEntry()
targetRps:=widget.NewEntry()


	form:=widget.NewForm(
		widget.NewFormItem("URL",url),
widget.NewFormItem("HTTP METHOD",httpsMethod),
widget.NewFormItem("REQUEST BODY",requestBody),
widget.NewFormItem("AUTH HEADER",authHeader),
widget.NewFormItem("RAMP CONFIG",rampConfig),
widget.NewFormItem("CONCURRENCY",concurrency),
widget.NewFormItem("HOME REGION",homeRegion),
widget.NewFormItem("TOTAL TIME",totalTime),
widget.NewFormItem("TARGET RPS",targetRps),
	)

return form
}
