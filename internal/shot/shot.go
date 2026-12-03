// Package shot рисует снимок экрана OpenComputers: PNG (для файлов и MCP) и ANSI (в консоль).
package shot

import (
	"bytes"
	"image"
	"image/color"
	"image/draw"
	"image/png"

	"oclink/internal/proto"

	"golang.org/x/image/font"
	"golang.org/x/image/font/gofont/gomono"
	"golang.org/x/image/font/opentype"
	"golang.org/x/image/math/fixed"
)

const (
	fontPx   = 20
	marginPx = 10
)

// cells раскладывает строку на клетки: по руне на клетку.
func cells(row string) []rune {
	out := make([]rune, 0, len(row))
	for _, r := range row {
		out = append(out, r)
	}
	return out
}

// expand разворачивает runs цветов в по-клеточный массив.
func expand(runs [][3]int64, w int) [][2]int64 {
	out := make([][2]int64, w)
	i := 0
	for _, r := range runs {
		for n := int64(0); n < r[2] && i < w; n++ {
			out[i] = [2]int64{r[0], r[1]}
			i++
		}
	}
	return out
}

func toColor(v int64) color.RGBA {
	return color.RGBA{uint8(v >> 16 & 0xFF), uint8(v >> 8 & 0xFF), uint8(v & 0xFF), 0xFF}
}

// Text возвращает содержимое экрана простым текстом.
func Text(s *proto.Shot) string {
	var b bytes.Buffer
	for i, row := range s.R {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(trimRight(row.T))
	}
	return b.String()
}

func trimRight(s string) string {
	out := []rune(s)
	for len(out) > 0 && (out[len(out)-1] == ' ' || out[len(out)-1] == 0) {
		out = out[:len(out)-1]
	}
	return string(out)
}

// ANSI рендерит экран truecolor-последовательностями (Windows Terminal, linux-терминалы).
func ANSI(s *proto.Shot) string {
	var b bytes.Buffer
	b.WriteString("\x1b[0m")
	for _, row := range s.R {
		rs := cells(row.T)
		col := expand(row.C, len(rs))
		i := 0
		for i < len(rs) {
			j := i
			for j < len(rs) && col[j] == col[i] {
				j++
			}
			fg, bg := toColor(col[i][0]), toColor(col[i][1])
			b.WriteString("\x1b[38;2;")
			b.WriteString(itoa(int(fg.R)))
			b.WriteByte(';')
			b.WriteString(itoa(int(fg.G)))
			b.WriteByte(';')
			b.WriteString(itoa(int(fg.B)))
			b.WriteString(";48;2;")
			b.WriteString(itoa(int(bg.R)))
			b.WriteByte(';')
			b.WriteString(itoa(int(bg.G)))
			b.WriteByte(';')
			b.WriteString(itoa(int(bg.B)))
			b.WriteString("m")
			for k := i; k < j; k++ {
				if rs[k] == 0 {
					b.WriteByte(' ')
				} else {
					b.WriteRune(rs[k])
				}
			}
			i = j
		}
		b.WriteString("\x1b[0m\r\n")
	}
	return b.String()
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	var b [3]byte
	n := 0
	for v > 0 {
		b[2-n] = byte('0' + v%10)
		v /= 10
		n++
	}
	return string(b[3-n:])
}

// PNG рендерит экран в картинку (шрифт Go Mono, моноширинный).
func PNG(s *proto.Shot) ([]byte, error) {
	f, err := opentype.Parse(gomono.TTF)
	if err != nil {
		return nil, err
	}
	face, err := opentype.NewFace(f, &opentype.FaceOptions{Size: fontPx, DPI: 72, Hinting: font.HintingFull})
	if err != nil {
		return nil, err
	}
	defer face.Close()
	adv, _ := face.GlyphAdvance('M')
	met := face.Metrics()
	cellW := int(adv.Ceil())
	if cellW < 4 {
		cellW = 12
	}
	cellH := int(met.Height.Ceil())
	ascent := met.Ascent.Ceil()

	w := marginPx*2 + s.W*cellW
	h := marginPx*2 + s.H*cellH
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	draw.Draw(img, img.Bounds(), image.NewUniform(color.RGBA{0, 0, 0, 255}), image.Point{}, draw.Src)

	d := &font.Drawer{Dst: img, Face: face}
	for y, row := range s.R {
		rs := cells(row.T)
		col := expand(row.C, len(rs))
		px0 := marginPx
		py0 := marginPx + y*cellH
		// фон
		i := 0
		for i < len(rs) {
			j := i
			for j < len(rs) && col[j] == col[i] {
				j++
			}
			c := toColor(col[i][1])
			draw.Draw(img, image.Rect(px0+i*cellW, py0, px0+j*cellW, py0+cellH), image.NewUniform(c), image.Point{}, draw.Src)
			i = j
		}
		// текст
		for i, r := range rs {
			if r == 0 || r == ' ' {
				continue
			}
			d.Dot = fixed.P(px0+i*cellW, py0+ascent)
			d.Src = image.NewUniform(toColor(col[i][0]))
			d.DrawString(string(r))
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
